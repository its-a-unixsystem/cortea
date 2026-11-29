"""Stage 4 multi-role Actor attribution, Preparer-Trap guard, Hypothesis Clustering & Smart Sampling."""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING, Any

from psycopg import Connection

from cortea import attribution, db, static_controls
from cortea.models import (
    ActorSuspect,
    ClusterKind,
    ConfidenceTier,
    Finding,
    HypothesisCluster,
    SampleProposal,
    Severity,
)
from cortea.scoring import DEFAULT_CONFIG, EntryRecord, EntryRiskResult

if TYPE_CHECKING:
    from cortea.dynamic_rules import DynamicRuleHit

_WORDS_RE = re.compile(r"[^a-z0-9]+")
_SLUG_RE = re.compile(r"[^A-Za-z0-9]+")
_SITE_LEAD_RE = re.compile(
    r"\b(stores?|warehouse|inventory|depot|stock|logistics|operations)\b",
    re.IGNORECASE,
)
_SUPERVISOR_RE = re.compile(
    r"\b(supervisor|lead|manager|director|head|chief|foreman)\b",
    re.IGNORECASE,
)


@dataclass(frozen=True, slots=True)
class _StaffMember:
    person_id: str
    employee_no: str
    name: str
    title: str
    department: str
    role_code: str
    site: str


def _words(value: str | None) -> str:
    return _WORDS_RE.sub(" ", (value or "").lower()).strip()


def _slug(value: str, max_len: int = 24) -> str:
    cleaned = _SLUG_RE.sub("_", value.strip()).strip("_").upper()
    return (cleaned or "UNKNOWN")[:max_len]


def _cfg(config: dict[str, Any], key: str) -> Any:
    return config.get(key, DEFAULT_CONFIG[key])


def _pg_text_array(values: list[str] | tuple[str, ...]) -> str:
    escaped = [v.replace("\\", "\\\\").replace('"', '\\"') for v in values]
    return "{" + ",".join(f'"{v}"' for v in escaped) + "}"


def _load_staff_context(
    conn: Connection[Any], config: dict[str, Any]
) -> tuple[
    dict[str, _StaffMember],
    dict[str, str],
    dict[str, str],
    dict[str, str],
    dict[str, set[str]],
]:
    """Load staff directory, lookup maps, effective role codes, and access rights."""
    roles_by_title: dict[str, list[str]] = defaultdict(list)
    for role, title, limit, unlimited, scope in conn.execute(
        "SELECT role_code, title, approval_limit_cents, is_unlimited, scope FROM authority_limits "
        "ORDER BY role_code"
    ):
        rkey = (role or "").strip().lower()
        tkey = (title or "").strip().lower()
        if tkey and (rkey, tkey, limit, bool(unlimited), (scope or "").strip().lower()) != (
            "staff", "general operational staff", 0, False, "none",
        ):
            roles_by_title[tkey].append(rkey)

    role_overrides = {
        _words(title): str(role).strip().lower()
        for title, role in (config.get("role_title_overrides") or {}).items()
    }

    rights_by_role: dict[str, set[str]] = defaultdict(set)
    for role_code, right_name in conn.execute("SELECT role_code, right_name FROM access_rights"):
        rights_by_role[(role_code or "").strip().lower()].add(_words(right_name))

    staff_by_pid: dict[str, _StaffMember] = {}
    pid_lookup: dict[str, str] = {}
    emp_to_pid: dict[str, str] = {}
    name_to_pid: dict[str, str] = {}
    ambiguous_names: set[str] = set()

    for pid, emp_no, name, title, dept, role_code, site in conn.execute(
        "SELECT person_id, employee_no, name, title, department, role_code, site FROM staff ORDER BY person_id"
    ):
        effective_role = role_overrides.get(_words(title))
        if effective_role is None:
            mapped = roles_by_title.get((title or "").strip().lower(), ())
            rec = (role_code or "").strip().lower()
            effective_role = rec if rec in mapped else (mapped[0] if len(mapped) == 1 else rec)

        member = _StaffMember(
            person_id=pid,
            employee_no=(emp_no or "").strip(),
            name=name or pid,
            title=title or "",
            department=dept or "",
            role_code=effective_role or "staff",
            site=(site or "").strip(),
        )
        staff_by_pid[pid] = member
        pid_lookup[pid.strip().lower()] = pid
        if member.employee_no:
            emp_to_pid[member.employee_no.lower()] = pid
        nkey = _words(member.name)
        if nkey:
            if nkey in name_to_pid and name_to_pid[nkey] != pid:
                ambiguous_names.add(nkey)
            else:
                name_to_pid[nkey] = pid

    for amb in ambiguous_names:
        name_to_pid.pop(amb, None)

    return staff_by_pid, pid_lookup, emp_to_pid, name_to_pid, rights_by_role


def _resolve_actor(
    raw_id: str | None,
    raw_name: str | None,
    pid_lookup: dict[str, str],
    emp_to_pid: dict[str, str],
    name_to_pid: dict[str, str],
) -> str | None:
    if raw_id:
        key = raw_id.strip().lower()
        if key and key != "-":
            if key in pid_lookup:
                return pid_lookup[key]
            if key in emp_to_pid:
                return emp_to_pid[key]
    if raw_name:
        key = raw_name.strip().lower()
        if key in pid_lookup:
            return pid_lookup[key]
        if key in emp_to_pid:
            return emp_to_pid[key]
        return name_to_pid.get(_words(raw_name))
    return None


def _match_site_leads(
    entry: EntryRecord,
    staff_by_pid: dict[str, _StaffMember],
    has_shrinkage: bool,
) -> list[str]:
    """Identify stock/site leads mentioned by site code in memo/doc without hardcoding company sites."""
    if not has_shrinkage:
        return []
    haystack = f"{entry.memo} {entry.document_number}".lower()
    matched_site_staff: list[_StaffMember] = []
    for member in staff_by_pid.values():
        if member.site and len(member.site) >= 2 and member.site.lower() in haystack:
            matched_site_staff.append(member)

    leads: list[str] = []
    if matched_site_staff:
        # Prefer stores/warehouse supervisors at the referenced site.
        for m in matched_site_staff:
            desc = f"{m.title} {m.department} {m.role_code}"
            if _SITE_LEAD_RE.search(desc) and _SUPERVISOR_RE.search(desc):
                leads.append(m.person_id)
        if not leads:
            for m in matched_site_staff:
                if _SUPERVISOR_RE.search(m.title):
                    leads.append(m.person_id)
        if not leads:
            leads.extend(m.person_id for m in matched_site_staff[:2])
    else:
        # Fallback: company-wide stores/warehouse supervisor when memo has no site token.
        for m in staff_by_pid.values():
            desc = f"{m.title} {m.department} {m.role_code}"
            if _SITE_LEAD_RE.search(desc) and _SUPERVISOR_RE.search(desc):
                leads.append(m.person_id)
                break
    return sorted(set(leads))


def _dedupe_preserve(items: list[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        if item and item not in seen:
            seen.add(item)
            out.append(item)
    return out


def rollup_and_cluster(
    conn: Connection[Any],
    schema_name: str,
    config: dict[str, Any],
    findings: list[Finding],
    risk_results: dict[str, EntryRiskResult],
    entry_map: dict[str, EntryRecord],
    *,
    dynamic_hits: Sequence[DynamicRuleHit] = (),
) -> tuple[list[ActorSuspect], list[HypothesisCluster]]:
    """Attribute scored entries to Actors, apply Preparer-Trap damping, build & persist clusters."""
    staff_by_pid, pid_lookup, emp_to_pid, name_to_pid, _rights_by_role = _load_staff_context(
        conn, config
    )
    tables = db.existing_tables(conn, schema_name)

    # Declared interests from disclosures table + DECLARED_INTEREST findings.
    declared_pids: set[str] = set()
    declared_sup_ids: set[str] = set()
    for pid, emp_name, sup_id in conn.execute(
        "SELECT person_id, employee_name, supplier_id FROM disclosures"
    ):
        resolved_pid = _resolve_actor(pid, emp_name, pid_lookup, emp_to_pid, name_to_pid)
        if resolved_pid:
            declared_pids.add(resolved_pid)
        if sup_id and sup_id.strip() not in ("", "-"):
            declared_sup_ids.add(sup_id.strip())
    for finding in findings:
        if finding.code == "DECLARED_INTEREST" and finding.actor_id:
            resolved_pid = _resolve_actor(
                finding.actor_id, None, pid_lookup, emp_to_pid, name_to_pid
            )
            if resolved_pid:
                declared_pids.add(resolved_pid)

    # Total ledger volume and distinct counterparties per actor (for Preparer-Trap dispersion).
    actor_entry_sets: dict[str, set[str]] = defaultdict(set)
    actor_party_sets: dict[str, set[str]] = defaultdict(set)
    for entry in entry_map.values():
        pkey = (
            entry.matched_supplier_id
            or entry.matched_customer_id
            or (entry.extracted_party_norm or None)
        )
        prep_pid = _resolve_actor(
            entry.preparer_id, entry.preparer_name, pid_lookup, emp_to_pid, name_to_pid
        )
        app_pid = _resolve_actor(
            entry.approver_id, entry.approver_name, pid_lookup, emp_to_pid, name_to_pid
        )
        for pid in {p for p in (prep_pid, app_pid) if p is not None}:
            actor_entry_sets[pid].add(entry.entry_number)
            if pkey:
                actor_party_sets[pid].add(pkey)

    dynamic_actors_by_entry: dict[str, list[str]] = defaultdict(list)
    for hit in dynamic_hits:
        if hit.entry_number and hit.actor_id:
            dynamic_actors_by_entry[hit.entry_number].append(hit.actor_id)

    # Multi-role attribution for unresolved scored entries above min_actor_entry_score.
    min_actor_score = float(_cfg(config, "min_actor_entry_score"))
    actor_entries: dict[str, list[tuple[str, str, EntryRiskResult, str | None]]] = defaultdict(list)
    entry_actors: dict[str, list[str]] = defaultdict(list)

    for en, res in risk_results.items():
        if res.is_resolved or res.final_score < min_actor_score:
            continue
        entry = entry_map.get(en)
        if entry is None:
            continue

        pkey = (
            entry.matched_supplier_id
            or entry.matched_customer_id
            or (entry.extracted_party_norm or entry.extracted_party or None)
        )
        involved: list[tuple[str, str]] = []
        prep_pid = _resolve_actor(
            entry.preparer_id, entry.preparer_name, pid_lookup, emp_to_pid, name_to_pid
        )
        app_pid = _resolve_actor(
            entry.approver_id, entry.approver_name, pid_lookup, emp_to_pid, name_to_pid
        )
        if prep_pid:
            involved.append((prep_pid, "preparer"))
        if app_pid and app_pid != prep_pid:
            involved.append((app_pid, "approver"))
        if entry.extracted_emp_no:
            claimant_pid = emp_to_pid.get(entry.extracted_emp_no.lower())
            if claimant_pid:
                rtype = "self_claimant" if claimant_pid in (prep_pid, app_pid) else "claimant"
                involved.append((claimant_pid, rtype))
        if entry.extracted_sr_no:
            sr_pid = emp_to_pid.get(entry.extracted_sr_no.lower())
            if sr_pid:
                involved.append((sr_pid, "sales_rep"))
        for lead_pid in _match_site_leads(
            entry, staff_by_pid, "B2_LARGE_STOCK_SHRINKAGE" in res.rule_codes
        ):
            involved.append((lead_pid, "site_lead"))
        for sig in res.signals:
            if sig.actor_id:
                sig_pid = _resolve_actor(
                    sig.actor_id, sig.actor_id, pid_lookup, emp_to_pid, name_to_pid
                )
                if sig_pid:
                    involved.append((sig_pid, "signal_actor"))
        for raw_dyn_actor in dynamic_actors_by_entry.get(en, ()):
            dyn_pid = _resolve_actor(
                raw_dyn_actor, raw_dyn_actor, pid_lookup, emp_to_pid, name_to_pid
            )
            if dyn_pid:
                involved.append((dyn_pid, "dynamic_rule_actor"))

        seen_pids: set[str] = set()
        for pid, rtype in involved:
            if pid not in seen_pids and pid in staff_by_pid:
                seen_pids.add(pid)
                actor_entries[pid].append((en, rtype, res, pkey))
                entry_actors[en].append(pid)

    # Fold in non-entry-level HIGH/CRITICAL findings attributed to staff actors.
    doc_level_exceptions: dict[str, list[Finding]] = defaultdict(list)
    for finding in findings:
        if (
            finding.entry_number is None
            and finding.actor_id
            and finding.severity in (Severity.CRITICAL, Severity.HIGH)
        ):
            pid = _resolve_actor(finding.actor_id, None, pid_lookup, emp_to_pid, name_to_pid)
            if pid:
                doc_level_exceptions[pid].append(finding)

    # Optional PBC document actor counts (forward-compatible with Ticket 08).
    pbc_doc_counts: dict[str, int] = {}
    if "pbc_document_actors" in tables:
        for actor_id, doc_cnt in conn.execute(
            "SELECT actor_id, COUNT(DISTINCT document_id) FROM pbc_document_actors "
            "WHERE actor_id IS NOT NULL GROUP BY actor_id"
        ):
            pid = _resolve_actor(actor_id, None, pid_lookup, emp_to_pid, name_to_pid)
            if pid:
                pbc_doc_counts[pid] = int(doc_cnt or 0)

    # Preparer-Trap parameters from rule_config.
    trap_min_entries = int(_cfg(config, "preparer_trap_min_entries"))
    trap_min_parties = int(_cfg(config, "preparer_trap_min_parties"))
    trap_max_share = float(_cfg(config, "preparer_trap_max_share"))
    trap_damping = float(_cfg(config, "preparer_trap_damping"))

    suspects: list[ActorSuspect] = []
    suspect_rows: list[tuple[Any, ...]] = []
    candidate_pids = sorted(set(actor_entries.keys()) | set(doc_level_exceptions.keys()))

    for pid in candidate_pids:
        member = staff_by_pid.get(pid)
        if member is None:
            continue
        elist = actor_entries.get(pid, [])
        doc_excs = doc_level_exceptions.get(pid, [])
        tot_vol = len(actor_entry_sets.get(pid, ()))
        tot_parties = len(actor_party_sets.get(pid, ()))

        rules_set: set[str] = set()
        party_risk: Counter[str] = Counter()
        raw_rwd = 0.0
        max_sc = 0.0
        has_self_app = False
        has_off_master = False

        for _, _, res, pkey in elist:
            rules_set.update(res.rule_codes)
            raw_rwd += res.risk_weighted_dollars
            max_sc = max(max_sc, res.final_score)
            if pkey:
                party_risk[pkey] += res.final_score
            if (
                "A_SELF_APPROVAL" in res.rule_codes
                or "B1_EXPENSE_CLAIMANT_SELF_APPROVED" in res.rule_codes
            ):
                has_self_app = True
            if "A_OFF_MASTER_COUNTERPARTY" in res.rule_codes:
                has_off_master = True

        for f in doc_excs:
            rules_set.add(f"DOC_{f.code}")
            max_sc = max(max_sc, 90.0)

        top_party, top_p_val = party_risk.most_common(1)[0] if party_risk else (None, 0.0)
        tot_p_val = sum(party_risk.values()) or 1.0
        top_share = round(top_p_val / tot_p_val, 4)

        # Peer-normalized Preparer-Trap dispersion guard:
        # High-volume dispersed clerk across many counterparties with low single-party concentration
        # and zero self-approvals / off-master wires -> 0.30x damping.
        is_prep_trap = (
            tot_vol >= min(trap_min_entries, 75)
            and tot_parties >= min(trap_min_parties, 15)
            and top_share < trap_max_share
            and not has_self_app
            and not has_off_master
        )

        diversity_bonus = len(rules_set) * 12.0
        concentration_bonus = 25.0 if (top_share >= 0.50 and len(elist) >= 2) else 0.0
        doc_bonus = 45.0 * len(doc_excs)
        base_culp = (
            max_sc
            + diversity_bonus
            + concentration_bonus
            + doc_bonus
            + min(raw_rwd / 2500.0, 80.0)
        )
        if is_prep_trap:
            base_culp *= trap_damping
        final_actor_score = round(base_culp, 2)

        top_ens = [
            item[0]
            for item in sorted(
                elist,
                key=lambda x: (x[2].final_score, x[2].amount_cents, x[0]),
                reverse=True,
            )[:3]
        ]
        is_declared = pid in declared_pids
        pbc_linked = pbc_doc_counts.get(pid, 0)

        suspect = ActorSuspect(
            actor_id=pid,
            name=member.name,
            role_code=member.role_code,
            score=final_actor_score,
            confidence_tier=ConfidenceTier.TIER_3_CIRCUMSTANTIAL,
            preparer_trap_likely=is_prep_trap,
            declared_interest=is_declared,
            pbc_documents_linked=pbc_linked,
        )
        suspects.append(suspect)
        suspect_rows.append(
            (
                pid,
                member.name,
                member.role_code,
                final_actor_score,
                ConfidenceTier.TIER_3_CIRCUMSTANTIAL.value,
                is_prep_trap,
                is_declared,
                pbc_linked,
                len(elist),
                tot_vol,
                tot_parties,
                top_party,
                top_share,
                _pg_text_array(sorted(rules_set)),
                _pg_text_array(top_ens),
                final_actor_score,
                is_prep_trap,
            )
        )

    suspects.sort(key=lambda s: (-s.score, s.actor_id))
    suspect_rows.sort(key=lambda r: (-float(r[3]), str(r[0])))

    # ------------------------------------------------------------------
    # Build Ranked Hypothesis Clusters & Smart Samples (1..3 decisive entries)
    # ------------------------------------------------------------------
    clusters_meta: list[tuple[HypothesisCluster, list[str], str]] = []
    clustered_entries: set[str] = set()
    used_cluster_ids: set[str] = set()

    def unique_cid(base: str) -> str:
        cid = base
        idx = 2
        while cid in used_cluster_ids:
            cid = f"{base}_{idx}"
            idx += 1
        used_cluster_ids.add(cid)
        return cid

    def collect_actor_ids(items: list[tuple[str, EntryRiskResult, EntryRecord]]) -> tuple[str, ...]:
        counts: Counter[str] = Counter()
        for en, _, _ in items:
            for pid in entry_actors.get(en, ()):
                counts[pid] += 1
        return tuple(pid for pid, _ in counts.most_common(6))

    # 1. SHELL_OR_OFF_MASTER_WIRE (grouped by unregistered counterparty)
    off_master_groups: dict[str, list[tuple[str, EntryRiskResult, EntryRecord]]] = defaultdict(list)
    for en, res in risk_results.items():
        if res.is_resolved:
            continue
        if "A_OFF_MASTER_COUNTERPARTY" in res.rule_codes:
            entry = entry_map[en]
            party_label = entry.extracted_party or entry.extracted_party_norm or "Unknown"
            off_master_groups[party_label].append((en, res, entry))

    # Count how many recurring (>= 3 entries) off-master payees each sole preparer handles
    # so we can distinguish a routine bulk wire preparer from a staffer running a private recurring payee.
    sole_prep_recurring_payees: dict[str, int] = defaultdict(int)
    for _items in off_master_groups.values():
        if len(_items) >= 3:
            _preps = {x[2].preparer_id for x in _items if x[2].preparer_id}
            if len(_preps) == 1:
                sole_prep_recurring_payees[next(iter(_preps))] += 1

    def _off_master_priority(items: list[tuple[str, EntryRiskResult, EntryRecord]]) -> tuple[int, int, float, float]:
        has_unauth_self = any(
            "A_SELF_APPROVAL" in x[1].rule_codes
            and "A_AUTHORITY_LIMIT_EXCEEDED" in x[1].rule_codes
            for x in items
        )
        preps = {x[2].preparer_id for x in items if x[2].preparer_id}
        is_private_recurring = (
            len(items) >= 4
            and len(preps) == 1
            and sole_prep_recurring_payees.get(next(iter(preps)), 0) <= 2
        )
        return (
            1 if has_unauth_self else 0,
            1 if is_private_recurring else 0,
            max(x[1].final_score for x in items),
            sum(x[2].total_debit_cents for x in items) / 100.0,
        )

    for party, items in sorted(
        off_master_groups.items(),
        key=lambda kv: (
            -_off_master_priority(kv[1])[0],
            -_off_master_priority(kv[1])[1],
            -_off_master_priority(kv[1])[2],
            -_off_master_priority(kv[1])[3],
            kv[0],
        ),
    )[:8]:
        items.sort(key=lambda x: (-x[1].final_score, -x[2].total_debit_cents, x[0]))
        tot_d = sum(x[2].total_debit_cents for x in items) / 100.0
        max_s = max(x[1].final_score for x in items)
        prio = _off_master_priority(items)
        unauth_self_bonus = 120.0 if prio[0] else 0.0
        private_recurring_bonus = 95.0 if (prio[1] and not prio[0]) else 0.0
        rank_score = round(
            min(max_s, 180.0) + unauth_self_bonus + private_recurring_bonus + min(tot_d / 10000.0, 25.0),
            2,
        )
        en_list = [x[0] for x in items]
        sample_ids = _dedupe_preserve(en_list[:2])
        clustered_entries.update(en_list)
        clusters_meta.append(
            (
                HypothesisCluster(
                    cluster_id=unique_cid(f"OFF_MASTER::{_slug(party)}"),
                    kind=ClusterKind.SHELL_OR_OFF_MASTER_WIRE.value,
                    title=f"Unregistered payee {party!r} ({len(items)} entries, ${tot_d:,.2f})",
                    score=rank_score,
                    entry_numbers=tuple(en_list),
                    candidate_actor_ids=collect_actor_ids(items),
                ),
                sample_ids,
                "Highest-scoring off-master wire(s) to verify bank confirmation, agreement, and beneficial owner.",
            )
        )

    # 2. UNRECOVERED_DUPLICATE_BILLING (grouped by supplier)
    dup_groups: dict[str, list[tuple[str, EntryRiskResult, EntryRecord]]] = defaultdict(list)
    for en, res in risk_results.items():
        if res.is_resolved:
            continue
        if (
            "B2_UNRECOVERED_DUPLICATE_INVOICE" in res.rule_codes
            or "B2_DUPLICATE_INVOICE_PAID" in res.rule_codes
        ):
            entry = entry_map[en]
            label = entry.extracted_party or entry.matched_supplier_id or entry.extracted_party_norm or "Unknown"
            dup_groups[label].append((en, res, entry))

    def _transposed_count(items: list[tuple[str, EntryRiskResult, EntryRecord]]) -> int:
        return sum(1 for x in items if "B2_TRANSPOSED_DUPLICATE_INVOICE" in x[1].rule_codes)

    for sup_label, items in sorted(
        dup_groups.items(),
        key=lambda kv: (-_transposed_count(kv[1]), -len(kv[1]), -sum(x[2].total_debit_cents for x in kv[1]), kv[0]),
    )[:10]:
        items.sort(
            key=lambda x: (
                -int("B2_TRANSPOSED_DUPLICATE_INVOICE" in x[1].rule_codes),
                -x[1].final_score,
                -x[2].total_debit_cents,
                x[0],
            )
        )
        tot_d = sum(x[2].total_debit_cents for x in items) / 100.0
        max_s = max(x[1].final_score for x in items)
        trans_bonus = 95.0 if _transposed_count(items) > 0 else 0.0
        rank_score = round(min(max_s, 160.0) + trans_bonus + min(len(items) * 2.0, 25.0) + min(tot_d / 10000.0, 20.0), 2)
        en_list = [x[0] for x in items]

        # Smart sample: primary duplicate bill + its linked duplicate bill (+ linked payment if 3rd).
        inv_items = [x for x in items if "B2_UNRECOVERED_DUPLICATE_INVOICE" in x[1].rule_codes]
        primary = inv_items[0] if inv_items else items[0]
        sample_ids = [primary[0]]
        for sig in primary[1].signals:
            if sig.rule_code == "B2_UNRECOVERED_DUPLICATE_INVOICE" and sig.linked_entry:
                sample_ids.append(sig.linked_entry)
                break
        for x in items:
            if "B2_DUPLICATE_INVOICE_PAID" in x[1].rule_codes:
                sample_ids.append(x[0])
                break
        sample_ids = _dedupe_preserve(sample_ids)[:3]
        clustered_entries.update(en_list)
        clusters_meta.append(
            (
                HypothesisCluster(
                    cluster_id=unique_cid(f"DUP_INV::{_slug(sup_label)}"),
                    kind=ClusterKind.UNRECOVERED_DUPLICATE_BILLING.value,
                    title=f"Unrecovered duplicate billing for {sup_label!r} ({len(items)} entries, ${tot_d:,.2f})",
                    score=rank_score,
                    entry_numbers=tuple(en_list),
                    candidate_actor_ids=collect_actor_ids(items),
                ),
                sample_ids,
                "Original invoice + fuzzy-duplicate partner (and payment) to inspect duplicate override and bank details.",
            )
        )

    # 3. RAPID_PAID_INSIDER_SUPPLIER (non-disclosed rapidly-paid / price-drifting / split AP suppliers)
    rapid_groups: dict[str, list[tuple[str, EntryRiskResult, EntryRecord]]] = defaultdict(list)
    for en, res in risk_results.items():
        if res.is_resolved:
            continue
        if "B3_RAPID_PAYMENT_OUTLIER" in res.rule_codes:
            entry = entry_map[en]
            if entry.matched_supplier_id and entry.matched_supplier_id in declared_sup_ids:
                continue
            label = entry.extracted_party or entry.matched_supplier_id or entry.extracted_party_norm or "Unknown"
            rapid_groups[label].append((en, res, entry))

    raw_source_actions = (
        config.get("source_actions") or static_controls.DEFAULT_CONFIG["source_actions"]
    )
    source_actions = {_words(k): str(v).strip().lower() for k, v in raw_source_actions.items()}

    def _source_action(source: str) -> str:
        key = _words(source)
        return source_actions.get(key, key)

    rapid_emitted = 0
    for sup_label, items in sorted(
        rapid_groups.items(),
        key=lambda kv: (-len(kv[1]), -sum(x[2].total_debit_cents for x in kv[1]), kv[0]),
    ):
        ap_count = sum(1 for _, _, je in items if _source_action(je.source) == "supplier_invoice")
        max_s = max(x[1].final_score for x in items)
        # Require repeated rapid-paid bills (>= 2 invoices) or multi-bucket synergy to suppress single-bill noise.
        if ap_count < 2 and max_s < 45.0:
            continue
        if rapid_emitted >= 10:
            break
        rapid_emitted += 1
        items.sort(key=lambda x: (-x[1].final_score, -x[2].total_debit_cents, x[0]))
        tot_d = sum(x[2].total_debit_cents for x in items) / 100.0
        rank_score = round(min(max_s, 140.0) + min(len(items) * 1.5, 30.0) + min(tot_d / 50000.0, 25.0), 2)
        en_list = [x[0] for x in items]

        # Smart sample: highest-scored invoice + its linked rapid payment.
        sample_ids = [items[0][0]]
        for sig in items[0][1].signals:
            if sig.rule_code == "B3_RAPID_PAYMENT_OUTLIER" and sig.linked_entry:
                sample_ids.append(sig.linked_entry)
                break
        sample_ids = _dedupe_preserve(sample_ids)[:3]
        clustered_entries.update(en_list)
        clusters_meta.append(
            (
                HypothesisCluster(
                    cluster_id=unique_cid(f"RAPID_PAY::{_slug(sup_label)}"),
                    kind=ClusterKind.RAPID_PAID_INSIDER_SUPPLIER.value,
                    title=f"Rapid-payment outlier supplier {sup_label!r} ({len(items)} entries, ${tot_d:,.2f})",
                    score=rank_score,
                    entry_numbers=tuple(en_list),
                    candidate_actor_ids=collect_actor_ids(items),
                ),
                sample_ids,
                "Fast-paid AP invoice + Cash Disbursement to inspect PO requester, goods receipt, and beneficial owner.",
            )
        )

    # 4. REVENUE_CUTOFF_OR_FAKE_SALES
    rev_items = [
        (en, res, entry_map[en])
        for en, res in risk_results.items()
        if not res.is_resolved
        and (
            "B2_UNSHIPPED_MANUAL_PRODUCT_SALE" in res.rule_codes
            or "B1_UNAPPROVED_MANUAL_SALE" in res.rule_codes
            or "B3_POST_PERIOD_CREDIT_REVERSAL" in res.rule_codes
        )
    ]
    if rev_items:
        rev_items.sort(
            key=lambda x: (
                -x[1].final_score,
                -x[2].total_debit_cents,
                x[0],
            )
        )
        tot_d = sum(x[2].total_debit_cents for x in rev_items) / 100.0
        max_s = max(x[1].final_score for x in rev_items)
        en_list = [x[0] for x in rev_items]
        sample_ids: list[str] = [rev_items[0][0]]
        for sig in rev_items[0][1].signals:
            if sig.linked_entry and sig.linked_entry in entry_map:
                sample_ids.append(sig.linked_entry)
                break
        for en, _, _ in rev_items:
            if len(_dedupe_preserve(sample_ids)) >= 3:
                break
            sample_ids.append(en)
        sample_ids = _dedupe_preserve(sample_ids)[:3]
        clustered_entries.update(en_list)
        clusters_meta.append(
            (
                HypothesisCluster(
                    cluster_id=unique_cid("REV_CUTOFF_AND_UNSHIPPED"),
                    kind=ClusterKind.REVENUE_CUTOFF_OR_FAKE_SALES.value,
                    title=f"Revenue cutoff & unshipped/unapproved sales ({len(rev_items)} entries, ${tot_d:,.2f})",
                    score=round(max_s + 45.0, 2),
                    entry_numbers=tuple(en_list),
                    candidate_actor_ids=collect_actor_ids(rev_items),
                ),
                sample_ids,
                "Outlier sales-rep cutoff sale + post-period credit note pair to identify premature billing pressure.",
            )
        )

    # 5. GHOST_OR_LEAVER_PAYROLL (ghost employee claims + flat-pay outlier payroll cohorts)
    ghost_items = [
        (en, res, entry_map[en])
        for en, res in risk_results.items()
        if not res.is_resolved
        and (
            "B1_GHOST_EMPLOYEE_CLAIM" in res.rule_codes
            or "B2_FLAT_OUTLIER_GHOST_PAYROLL" in res.rule_codes
        )
    ]
    if ghost_items:
        ghost_items.sort(key=lambda x: (-x[1].final_score, x[2].posting_date or date.min, x[0]))
        tot_d = sum(x[2].total_debit_cents for x in ghost_items) / 100.0
        max_s = max(x[1].final_score for x in ghost_items)
        en_list = [x[0] for x in ghost_items]
        # Sample 1 earliest entry per distinct employee so all ghost employees are probed efficiently.
        ghost_sample: list[str] = []
        seen_emps: set[str] = set()
        for en, _, je in ghost_items:
            emp_key = (je.extracted_emp_no or en).lower()
            if emp_key not in seen_emps:
                seen_emps.add(emp_key)
                ghost_sample.append(en)
            if len(ghost_sample) >= 3:
                break
        clustered_entries.update(en_list)
        clusters_meta.append(
            (
                HypothesisCluster(
                    cluster_id=unique_cid("GHOST_PAYROLL_COHORT"),
                    kind=ClusterKind.GHOST_OR_LEAVER_PAYROLL.value,
                    title=f"Ghost or flat-pay outlier payroll/claims ({len(ghost_items)} entries, ${tot_d:,.2f})",
                    score=round(max_s + 165.0, 2),
                    entry_numbers=tuple(en_list),
                    candidate_actor_ids=collect_actor_ids(ghost_items),
                ),
                ghost_sample or en_list[:3],
                "Earliest payroll/claim entry per distinct suspect employee to verify HR creation record and bank account.",
            )
        )

    # 6A. SELF_APPROVED_EXPENSES (executives/managers self-approving their own expense claims)
    self_ec_items = [
        (en, res, entry_map[en])
        for en, res in risk_results.items()
        if not res.is_resolved
        and en not in clustered_entries
        and "B1_EXPENSE_CLAIMANT_SELF_APPROVED" in res.rule_codes
    ]
    if self_ec_items:
        self_ec_items.sort(key=lambda x: (-x[1].final_score, -x[2].total_debit_cents, x[0]))
        tot_d = sum(x[2].total_debit_cents for x in self_ec_items) / 100.0
        max_s = max(x[1].final_score for x in self_ec_items)
        en_list = [x[0] for x in self_ec_items]
        self_sample: list[str] = []
        seen_self: set[str] = set()
        for en, _, je in self_ec_items:
            ckey = (je.preparer_id or je.extracted_emp_no or en).lower()
            if ckey not in seen_self:
                seen_self.add(ckey)
                self_sample.append(en)
            if len(self_sample) >= 2:
                break
        clustered_entries.update(en_list)
        clusters_meta.append(
            (
                HypothesisCluster(
                    cluster_id=unique_cid("SELF_APPROVED_EXPENSES"),
                    kind=ClusterKind.EXPENSE_REIMBURSEMENT_FRAUD.value,
                    title=f"Self-approved expense claims ({len(self_ec_items)} entries, ${tot_d:,.2f})",
                    score=round(min(max_s, 140.0) + 120.0, 2),
                    entry_numbers=tuple(en_list),
                    candidate_actor_ids=collect_actor_ids(self_ec_items),
                ),
                self_sample or en_list[:2],
                "Self-approved expense claims to verify personnel file, related-party ties, and receipts.",
            )
        )

    # 6B. EXPENSE_REIMBURSEMENT_FRAUD (sub-threshold structuring & outlier non-whole-dollar claimants)
    ec_items = [
        (en, res, entry_map[en])
        for en, res in risk_results.items()
        if not res.is_resolved
        and en not in clustered_entries
        and (
            "B2_OUTLIER_EXPENSE_CLAIMANT" in res.rule_codes
            or "B2_SPLIT_EXPENSE_CLAIMS" in res.rule_codes
            or "B2_UNDER_EXPENSE_THRESHOLD" in res.rule_codes
            or (
                _source_action(entry_map[en].source) == "expense_claim"
                and res.final_score >= 30.0
            )
        )
    ]
    if ec_items:
        ec_items.sort(
            key=lambda x: (
                -int("B2_OUTLIER_EXPENSE_CLAIMANT" in x[1].rule_codes),
                -x[1].final_score,
                -x[2].total_debit_cents,
                x[0],
            )
        )
        tot_d = sum(x[2].total_debit_cents for x in ec_items) / 100.0
        max_s = max(x[1].final_score for x in ec_items)
        en_list = [x[0] for x in ec_items]
        ec_sample: list[str] = []
        seen_claimants: set[str] = set()
        for en, _, je in ec_items:
            ckey = (je.preparer_id or je.extracted_emp_no or en).lower()
            if ckey not in seen_claimants:
                seen_claimants.add(ckey)
                ec_sample.append(en)
            if len(ec_sample) >= 2:
                break
        clustered_entries.update(en_list)
        clusters_meta.append(
            (
                HypothesisCluster(
                    cluster_id=unique_cid("EXPENSE_CLAIM_ABUSE"),
                    kind=ClusterKind.EXPENSE_REIMBURSEMENT_FRAUD.value,
                    title=f"Structured & outlier non-whole-dollar expense claims ({len(ec_items)} entries, ${tot_d:,.2f})",
                    score=round(min(max_s, 140.0) + 115.0, 2),
                    entry_numbers=tuple(en_list),
                    candidate_actor_ids=collect_actor_ids(ec_items),
                ),
                ec_sample or en_list[:2],
                "Top sub-threshold non-whole-dollar expense claims per distinct claimant to compare against original receipts.",
            )
        )

    # 7. INVENTORY_SHRINKAGE_OR_MISCOUNT
    inv_items = [
        (en, res, entry_map[en])
        for en, res in risk_results.items()
        if not res.is_resolved and "B2_LARGE_STOCK_SHRINKAGE" in res.rule_codes
    ]
    if inv_items:
        inv_items.sort(key=lambda x: (-x[2].total_debit_cents, -x[1].final_score, x[0]))
        tot_d = sum(x[2].total_debit_cents for x in inv_items) / 100.0
        max_s = max(x[1].final_score for x in inv_items)
        en_list = [x[0] for x in inv_items]
        clustered_entries.update(en_list)
        clusters_meta.append(
            (
                HypothesisCluster(
                    cluster_id=unique_cid("STOCK_SHRINKAGE_VARIANCE"),
                    kind=ClusterKind.INVENTORY_SHRINKAGE_OR_MISCOUNT.value,
                    title=f"Outlier inventory shrinkage write-offs ({len(inv_items)} entries, ${tot_d:,.2f})",
                    score=round(max_s + 30.0, 2),
                    entry_numbers=tuple(en_list),
                    candidate_actor_ids=collect_actor_ids(inv_items),
                ),
                en_list[:2],
                "Largest stock-count shrinkage adjustment(s) to compare signed count sheets against stores logs.",
            )
        )

    # 8. COVENANT_OR_TAX_VARIANCE (schedule / opening-item tie-out mismatches)
    tieout_items = [
        (en, res, entry_map[en])
        for en, res in risk_results.items()
        if not res.is_resolved
        and en not in clustered_entries
        and (
            "A_SCHEDULE_MISMATCH" in res.rule_codes
            or "A_OPENING_ITEM_MISMATCH" in res.rule_codes
        )
    ]
    if tieout_items:
        tieout_items.sort(key=lambda x: (-x[1].final_score, -x[2].total_debit_cents, x[0]))
        tot_d = sum(x[2].total_debit_cents for x in tieout_items) / 100.0
        max_s = max(x[1].final_score for x in tieout_items)
        en_list = [x[0] for x in tieout_items]
        clustered_entries.update(en_list)
        clusters_meta.append(
            (
                HypothesisCluster(
                    cluster_id=unique_cid("SCHEDULE_TIEOUT_VARIANCE"),
                    kind=ClusterKind.COVENANT_OR_TAX_VARIANCE.value,
                    title=f"Schedule & subledger tie-out variances ({len(tieout_items)} entries, ${tot_d:,.2f})",
                    score=round(max_s + 25.0, 2),
                    entry_numbers=tuple(en_list),
                    candidate_actor_ids=collect_actor_ids(tieout_items),
                ),
                en_list[:3],
                "Schedule/opening-item variance entries to verify supporting contracts and statements.",
            )
        )

    # 9. AP structuring / price-drift / threshold-evasion clusters for remaining AP entries.
    ap_struct_groups: dict[str, list[tuple[str, EntryRiskResult, EntryRecord]]] = defaultdict(list)
    for en, res in risk_results.items():
        if res.is_resolved or en in clustered_entries:
            continue
        if (
            "B2_SPLIT_AP_UNDER_THRESHOLD" in res.rule_codes
            or "B2_SUPPLIER_PRICE_DRIFT" in res.rule_codes
            or "B2_UNDER_AP_THRESHOLD" in res.rule_codes
        ):
            entry = entry_map[en]
            label = entry.extracted_party or entry.matched_supplier_id or entry.extracted_party_norm or "Unknown"
            ap_struct_groups[label].append((en, res, entry))

    ap_struct_emitted = 0
    for sup_label, items in sorted(
        ap_struct_groups.items(),
        key=lambda kv: (-sum(x[2].total_debit_cents for x in kv[1]), kv[0]),
    ):
        max_s = max(x[1].final_score for x in items)
        if len(items) < 2 and max_s < 45.0:
            continue
        if ap_struct_emitted >= 10:
            break
        ap_struct_emitted += 1
        items.sort(key=lambda x: (-x[1].final_score, -x[2].total_debit_cents, x[0]))
        tot_d = sum(x[2].total_debit_cents for x in items) / 100.0
        en_list = [x[0] for x in items]
        clustered_entries.update(en_list)
        clusters_meta.append(
            (
                HypothesisCluster(
                    cluster_id=unique_cid(f"AP_STRUCT::{_slug(sup_label)}"),
                    kind=ClusterKind.RAPID_PAID_INSIDER_SUPPLIER.value,
                    title=f"AP split/threshold/spend-drift pattern for {sup_label!r} ({len(items)} entries, ${tot_d:,.2f})",
                    score=round(max_s + len(items) * 3.0 + min(tot_d / 10000.0, 30.0), 2),
                    entry_numbers=tuple(en_list),
                    candidate_actor_ids=collect_actor_ids(items),
                ),
                en_list[:3],
                "Representative split/threshold/price-drift supplier bills to verify purchase authorization and pricing.",
            )
        )

    # 10. Remaining high-risk direct GL wire bypasses or multi-bucket control breaches.
    gl_wire_items = [
        (en, res, entry_map[en])
        for en, res in risk_results.items()
        if not res.is_resolved
        and en not in clustered_entries
        and "B2_DIRECT_GL_WIRE_BYPASS" in res.rule_codes
        and res.final_score >= 35.0
    ]
    if gl_wire_items:
        gl_wire_items.sort(key=lambda x: (-x[1].final_score, -x[2].total_debit_cents, x[0]))
        tot_d = sum(x[2].total_debit_cents for x in gl_wire_items) / 100.0
        max_s = max(x[1].final_score for x in gl_wire_items)
        en_list = [x[0] for x in gl_wire_items]
        clustered_entries.update(en_list)
        clusters_meta.append(
            (
                HypothesisCluster(
                    cluster_id=unique_cid("DIRECT_GL_WIRE_BYPASS"),
                    kind=ClusterKind.SHELL_OR_OFF_MASTER_WIRE.value,
                    title=f"Direct GL cash wires bypassing AP ({len(gl_wire_items)} entries, ${tot_d:,.2f})",
                    score=round(max_s + min(tot_d / 10000.0, 30.0), 2),
                    entry_numbers=tuple(en_list),
                    candidate_actor_ids=collect_actor_ids(gl_wire_items),
                ),
                en_list[:3],
                "Highest-scoring direct GL wires bypassing AP controls to inspect wire authorization and recipient.",
            )
        )

    # 11. Live Dynamic Rule clusters (DYNAMIC_RULE or custom cluster_kind per rule).
    dyn_hits_by_rule: dict[str, list[DynamicRuleHit]] = defaultdict(list)
    for hit in dynamic_hits:
        if (
            hit.entry_number
            and hit.entry_number in risk_results
            and hit.entry_number in entry_map
            and not risk_results[hit.entry_number].is_resolved
        ):
            dyn_hits_by_rule[hit.rule.code].append(hit)

    for rule_code in sorted(dyn_hits_by_rule):
        rule_hits = dyn_hits_by_rule[rule_code]
        rule_spec = rule_hits[0].rule
        unique_ens = _dedupe_preserve([h.entry_number for h in rule_hits if h.entry_number])
        items = [(en, risk_results[en], entry_map[en]) for en in unique_ens]
        if not items:
            continue
        items.sort(key=lambda x: (-x[1].final_score, -x[2].total_debit_cents, x[0]))
        tot_d = sum(x[2].total_debit_cents for x in items) / 100.0
        max_s = max(x[1].final_score for x in items)
        en_list = [x[0] for x in items]
        custom_kinds = [h.cluster_kind for h in rule_hits if h.cluster_kind]
        cluster_kind = custom_kinds[0] if custom_kinds else ClusterKind.DYNAMIC_RULE.value

        explicit_actors: list[str] = []
        for h in rule_hits:
            if h.actor_id:
                resolved = _resolve_actor(
                    h.actor_id, h.actor_id, pid_lookup, emp_to_pid, name_to_pid
                )
                if resolved:
                    explicit_actors.append(resolved)
        cand_actors = tuple(
            _dedupe_preserve(explicit_actors + list(collect_actor_ids(items)))[:6]
        )

        title = (
            f"Dynamic rule {rule_spec.code}: {rule_spec.description} "
            f"({len(items)} entries, ${tot_d:,.2f})"
            if rule_spec.description
            else f"Dynamic rule {rule_spec.code} ({len(items)} entries, ${tot_d:,.2f})"
        )
        rationale = (
            rule_spec.description
            or f"Entries flagged by live Dynamic Rule {rule_spec.code}."
        )
        clustered_entries.update(en_list)
        clusters_meta.append(
            (
                HypothesisCluster(
                    cluster_id=unique_cid(f"DYN_RULE::{_slug(rule_spec.code, max_len=32)}"),
                    kind=cluster_kind,
                    title=title,
                    score=round(max_s + len(items) * 4.0 + min(tot_d / 10000.0, 40.0), 2),
                    entry_numbers=tuple(en_list),
                    candidate_actor_ids=cand_actors,
                ),
                en_list[:3],
                rationale,
            )
        )

    clusters_meta.sort(key=lambda item: (-item[0].score, item[0].cluster_id))
    clusters = [item[0] for item in clusters_meta]

    # Persist actor_suspects, hypothesis_clusters, and cluster_entries via COPY.
    cluster_rows: list[tuple[Any, ...]] = []
    cluster_entry_rows: list[tuple[Any, ...]] = []
    for cluster, sample_ids, rationale in clusters_meta:
        cluster_rows.append(
            (
                cluster.cluster_id,
                cluster.kind,
                cluster.title,
                cluster.score,
                _pg_text_array(cluster.entry_numbers),
                _pg_text_array(cluster.candidate_actor_ids),
                _pg_text_array(sample_ids),
                rationale,
            )
        )
        for rank, en in enumerate(cluster.entry_numbers, start=1):
            sc = risk_results[en].final_score if en in risk_results else 0.0
            cluster_entry_rows.append((cluster.cluster_id, en, sc, rank))

    with conn.cursor() as cur:
        if suspect_rows:
            db.stream_copy_rows(
                cur,
                "actor_suspects",
                (
                    "actor_id",
                    "name",
                    "role_code",
                    "score",
                    "confidence_tier",
                    "preparer_trap_likely",
                    "declared_interest",
                    "pbc_documents_linked",
                    "flagged_entries_count",
                    "total_ledger_entries",
                    "distinct_counterparties",
                    "top_counterparty",
                    "top_counterparty_share",
                    "distinct_rules",
                    "sample_entries",
                    "base_score",
                    "base_preparer_trap",
                ),
                suspect_rows,
            )
        if cluster_rows:
            db.stream_copy_rows(
                cur,
                "hypothesis_clusters",
                (
                    "cluster_id",
                    "kind",
                    "title",
                    "score",
                    "entry_numbers",
                    "candidate_actor_ids",
                    "sample_entry_numbers",
                    "rationale",
                ),
                cluster_rows,
            )
        if cluster_entry_rows:
            db.stream_copy_rows(
                cur,
                "cluster_entries",
                ("cluster_id", "entry_number", "entry_score", "rank_in_cluster"),
                cluster_entry_rows,
            )

    if "pbc_documents" in tables:
        attribution.sync_pbc_attribution(conn, schema_name, config=config, only_unindexed=True)
        suspects = list_suspects(conn, schema_name, limit=max(len(suspects) + 100, 250))

    return suspects, clusters


def _require_ingested(conn: Connection[Any], schema_name: str) -> set[str]:
    tables = db.existing_tables(conn, schema_name)
    if "journal_entries" not in tables:
        raise ValueError(
            f"Dataset {schema_name!r} has not been ingested yet. "
            f"Run 'cortea --dataset {schema_name} --ingest' first."
        )
    db.set_search_path(conn, schema_name)
    return tables


def list_clusters(conn: Connection[Any], schema_name: str) -> list[HypothesisCluster]:
    """Read persisted Hypothesis Clusters ordered by descending rank score."""
    tables = _require_ingested(conn, schema_name)
    if "hypothesis_clusters" not in tables:
        return []
    rows = conn.execute(
        """
        SELECT cluster_id, kind, title, score, entry_numbers, candidate_actor_ids
        FROM hypothesis_clusters
        ORDER BY score DESC, cluster_id ASC
        """
    ).fetchall()
    return [
        HypothesisCluster(
            cluster_id=str(cid),
            kind=str(kind),
            title=str(title),
            score=float(score),
            entry_numbers=tuple(entries or ()),
            candidate_actor_ids=tuple(actors or ()),
        )
        for cid, kind, title, score, entries, actors in rows
    ]


def list_suspects(
    conn: Connection[Any], schema_name: str, *, limit: int = 25
) -> list[ActorSuspect]:
    """Read persisted ranked suspect Actors ordered by descending culpability score."""
    if limit < 1:
        raise ValueError("limit must be at least 1.")
    tables = _require_ingested(conn, schema_name)
    if "actor_suspects" not in tables:
        return []
    rows = conn.execute(
        """
        SELECT actor_id, name, role_code, score, confidence_tier,
               preparer_trap_likely, declared_interest, pbc_documents_linked
        FROM actor_suspects
        ORDER BY
            CASE confidence_tier
                WHEN 'TIER_1_PROVEN' THEN 1
                WHEN 'TIER_2_CORROBORATED' THEN 2
                ELSE 3
            END ASC,
            score DESC,
            actor_id ASC
        LIMIT %s
        """,
        (limit,),
    ).fetchall()
    return [
        ActorSuspect(
            actor_id=str(actor_id),
            name=str(name),
            role_code=role_code,
            score=float(score),
            confidence_tier=ConfidenceTier(tier),
            preparer_trap_likely=bool(prep_trap),
            declared_interest=bool(declared),
            pbc_documents_linked=int(pbc_docs or 0),
        )
        for actor_id, name, role_code, score, tier, prep_trap, declared, pbc_docs in rows
    ]


def propose_sample(
    conn: Connection[Any], schema_name: str, *, max_per_cluster: int = 3
) -> list[SampleProposal]:
    """Select 1..N highest-information Journal Entries per cluster and compute net new Metered Units."""
    if max_per_cluster < 1:
        raise ValueError("max_per_cluster must be at least 1.")
    tables = _require_ingested(conn, schema_name)
    if "hypothesis_clusters" not in tables:
        return []

    cached_entries: set[str] = set()
    if "pbc_entry_cache" in tables:
        cached_entries = {
            str(row[0]) for row in conn.execute("SELECT entry_number FROM pbc_entry_cache")
        }

    rows = conn.execute(
        """
        SELECT cluster_id, kind, sample_entry_numbers, entry_numbers
        FROM hypothesis_clusters
        ORDER BY score DESC, cluster_id ASC
        """
    ).fetchall()

    proposals: list[SampleProposal] = []
    for cid, kind, sample_entries, all_entries in rows:
        ordered = _dedupe_preserve(list(sample_entries or ()) + list(all_entries or ()))
        selected = ordered[:max_per_cluster]
        if not selected:
            continue
        uncached = [en for en in selected if en not in cached_entries]
        cached = [en for en in selected if en in cached_entries]
        prioritized = tuple(uncached + cached)
        proposals.append(
            SampleProposal(
                cluster_id=str(cid),
                kind=str(kind),
                proposed_entry_numbers=prioritized,
                net_new_unit_cost=len(uncached),
                cached_entry_numbers=tuple(cached),
            )
        )
    # Prioritize clusters that still require net-new PBC units ahead of fully-cached clusters
    # while preserving descending cluster score within each group (Python sort is stable).
    proposals.sort(key=lambda p: 0 if p.net_new_unit_cost > 0 else 1)
    return proposals
