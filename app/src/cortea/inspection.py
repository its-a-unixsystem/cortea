"""Stage 4 entity and document inspection across Actors, Counterparties, Clusters, Entries, Records & PBC."""

from __future__ import annotations

import re
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from psycopg import Connection, sql

from cortea import db
from cortea.ledger import norm_entity_name
from cortea.models import InspectionView

_ENTRY_REF_RE = re.compile(r"\bGJ-\d{4}-\d+\b", re.IGNORECASE)
_WORDS_RE = re.compile(r"[^a-z0-9]+")


def _words(value: str | None) -> str:
    return _WORDS_RE.sub(" ", (value or "").lower()).strip()


def _json_safe(value: Any) -> Any:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    return value


def _excerpt(text: str | None, max_len: int = 320) -> str:
    cleaned = " ".join((text or "").split())
    if len(cleaned) <= max_len:
        return cleaned
    return cleaned[: max_len - 3] + "..."


def _require_ingested(conn: Connection[Any], schema_name: str) -> set[str]:
    if not db.schema_exists(conn, schema_name):
        raise ValueError(
            f"Dataset {schema_name!r} has not been ingested yet. "
            f"Run 'cortea --dataset {schema_name} --ingest' first."
        )
    tables = db.existing_tables(conn, schema_name)
    if "journal_entries" not in tables:
        raise ValueError(
            f"Dataset {schema_name!r} has not been ingested yet (missing journal_entries table). "
            f"Run 'cortea --dataset {schema_name} --ingest' first."
        )
    db.set_search_path(conn, schema_name)
    return tables


def _fetch_pbc_docs_for_entries(
    conn: Connection[Any],
    tables: set[str],
    entry_numbers: list[str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Return (pbc_documents, pbc_actors) linked to any entry in entry_numbers."""
    if not entry_numbers or "pbc_documents" not in tables:
        return [], []
    doc_ids: set[str] = set()
    if "pbc_entry_cache" in tables:
        for (raw_ids,) in conn.execute(
            "SELECT document_ids FROM pbc_entry_cache WHERE entry_number = ANY(%s)",
            (entry_numbers,),
        ):
            for did in raw_ids or ():
                doc_ids.add(str(did))

    rows = conn.execute(
        """
        SELECT document_id, entry_number, filename, content_type, sha256, local_path,
               kv_json, raw_text
        FROM pbc_documents
        WHERE entry_number = ANY(%s) OR document_id = ANY(%s)
        ORDER BY entry_number, document_id
        """,
        (entry_numbers, sorted(doc_ids)),
    ).fetchall()

    docs = [
        {
            "document_id": str(doc_id),
            "entry_number": str(en),
            "filename": str(fn),
            "content_type": str(ct or ""),
            "sha256": str(sha),
            "local_path": str(lpath or ""),
            "kv": _json_safe(kv or {}),
            "raw_text_excerpt": _excerpt(raw_text),
        }
        for doc_id, en, fn, ct, sha, lpath, kv, raw_text in rows
    ]

    actors: list[dict[str, Any]] = []
    if docs and "pbc_document_actors" in tables:
        fetched_ids = [d["document_id"] for d in docs]
        for row in conn.execute(
            """
            SELECT document_id, entry_number, actor_id, actor_name,
                   evidentiary_role, is_active_culpability, evidence_excerpt,
                   counterparty_id, counterparty_name, details_json
            FROM pbc_document_actors
            WHERE document_id = ANY(%s)
            ORDER BY is_active_culpability DESC, actor_id, evidentiary_role
            """,
            (fetched_ids,),
        ):
            actors.append(
                {
                    "document_id": str(row[0]),
                    "entry_number": str(row[1]),
                    "actor_id": str(row[2]) if row[2] else None,
                    "actor_name": str(row[3] or ""),
                    "evidentiary_role": str(row[4]),
                    "is_active_culpability": bool(row[5]),
                    "evidence_excerpt": str(row[6] or ""),
                    "counterparty_id": str(row[7]) if row[7] else None,
                    "counterparty_name": str(row[8]) if row[8] else None,
                    "details": _json_safe(row[9] or {}),
                }
            )
    return docs, actors


def _fetch_disclosures_matching(
    conn: Connection[Any],
    tables: set[str],
    *,
    actor_ids: set[str] | None = None,
    supplier_ids: set[str] | None = None,
    party_norms: set[str] | None = None,
) -> list[dict[str, Any]]:
    if "disclosures" not in tables:
        return []
    out: list[dict[str, Any]] = []
    aids = actor_ids or set()
    sids = supplier_ids or set()
    pnorms = {p for p in (party_norms or set()) if len(p) >= 3}

    for disc_id, filed_on, pid, emp_name, sup_name, sup_id, nature in conn.execute(
        """
        SELECT disclosure_id, filed_on, person_id, employee_name, supplier_name, supplier_id, nature
        FROM disclosures
        ORDER BY disclosure_id
        """
    ):
        sid_clean = str(sup_id).strip() if sup_id and str(sup_id).strip() not in {"", "-"} else None
        snorm = norm_entity_name(str(sup_name or ""))
        nnorm = norm_entity_name(str(nature or ""))
        matched = False
        if pid and str(pid) in aids or sid_clean and sid_clean in sids or pnorms and (snorm in pnorms or any(p in nnorm for p in pnorms)):
            matched = True
        if matched:
            out.append(
                {
                    "disclosure_id": int(disc_id),
                    "filed_on": _json_safe(filed_on),
                    "person_id": str(pid) if pid else None,
                    "employee_name": str(emp_name or ""),
                    "supplier_name": str(sup_name or ""),
                    "supplier_id": sid_clean,
                    "nature": str(nature or ""),
                }
            )
    return out


def _fetch_company_docs_for_terms(
    conn: Connection[Any],
    tables: set[str],
    terms: set[str],
    *,
    limit: int = 10,
) -> list[dict[str, Any]]:
    if "company_documents" not in tables or not terms:
        return []
    clean_terms = [t.strip().lower() for t in terms if t and len(t.strip()) >= 3]
    if not clean_terms:
        return []
    matches: list[dict[str, Any]] = []
    for doc_path, doc_kind, subject_ids, title, raw_text in conn.execute(
        "SELECT doc_path, doc_kind, subject_ids, title, raw_text FROM company_documents ORDER BY doc_path"
    ):
        subj_str = str(subject_ids or "").lower()
        title_low = str(title or "").lower()
        body_low = str(raw_text or "").lower()
        if any(t in subj_str or t in title_low or t in body_low for t in clean_terms):
            matches.append(
                {
                    "doc_path": str(doc_path),
                    "doc_kind": str(doc_kind),
                    "title": str(title or ""),
                    "subject_ids": [s.strip() for s in str(subject_ids or "").split("|") if s.strip()],
                }
            )
            if len(matches) >= limit:
                break
    return matches


def _inspect_journal_entry(
    conn: Connection[Any], tables: set[str], entry_number: str
) -> InspectionView | None:
    row = conn.execute(
        """
        SELECT entry_number, posting_date, period, fiscal_year, source, document_number, memo,
               line_count, total_debit_cents, total_credit_cents,
               preparer_name, preparer_id, approver_name, approver_id,
               debit_accounts, credit_accounts, extracted_party, extracted_party_norm,
               matched_supplier_id, matched_customer_id, extracted_emp_no, extracted_sr_no
        FROM journal_entries
        WHERE upper(entry_number) = upper(%s)
        """,
        (entry_number,),
    ).fetchone()
    if row is None:
        return None

    en = str(row[0])
    entry_dict = {
        "entry_number": en,
        "posting_date": _json_safe(row[1]),
        "period": str(row[2]),
        "fiscal_year": int(row[3]),
        "source": str(row[4]),
        "document_number": str(row[5] or ""),
        "memo": str(row[6] or ""),
        "line_count": int(row[7]),
        "total_debit_cents": int(row[8]),
        "total_credit_cents": int(row[9]),
        "preparer_name": str(row[10] or ""),
        "preparer_id": str(row[11]) if row[11] else None,
        "approver_name": str(row[12] or ""),
        "approver_id": str(row[13]) if row[13] else None,
        "debit_accounts": list(row[14] or ()),
        "credit_accounts": list(row[15] or ()),
        "extracted_party": str(row[16]) if row[16] else None,
        "matched_supplier_id": str(row[18]) if row[18] else None,
        "matched_customer_id": str(row[19]) if row[19] else None,
        "extracted_emp_no": str(row[20]) if row[20] else None,
        "extracted_sr_no": str(row[21]) if row[21] else None,
    }

    lines = [
        {
            "line_num": int(r[0]),
            "line_id": str(r[1]),
            "account_code": str(r[2]),
            "account_full": str(r[3]),
            "debit_cents": int(r[4]),
            "credit_cents": int(r[5]),
            "memo": str(r[6] or ""),
            "preparer_id": str(r[7]) if r[7] else None,
            "approver_id": str(r[8]) if r[8] else None,
        }
        for r in conn.execute(
            """
            SELECT line_num, line_id, account_code, account_full, debit_cents, credit_cents,
                   memo, preparer_id, approver_id
            FROM journal_lines
            WHERE entry_number = %s
            ORDER BY line_num
            """,
            (en,),
        )
    ]

    risk_score: dict[str, Any] | None = None
    rules_hit: set[str] = set()
    exoneration_cues: list[dict[str, Any]] = []
    if "entry_risk_scores" in tables:
        rs = conn.execute(
            """
            SELECT raw_points, buckets_hit, synergy_mult, is_resolved, resolved_by,
                   final_score, amount_cents, risk_weighted_dollars, rule_codes
            FROM entry_risk_scores
            WHERE entry_number = %s
            """,
            (en,),
        ).fetchone()
        if rs is not None:
            rcodes = list(rs[8] or ())
            rules_hit.update(rcodes)
            risk_score = {
                "raw_points": float(rs[0]),
                "buckets_hit": int(rs[1]),
                "synergy_mult": float(rs[2]),
                "is_resolved": bool(rs[3]),
                "resolved_by": str(rs[4]) if rs[4] else None,
                "final_score": float(rs[5]),
                "amount_cents": int(rs[6]),
                "risk_weighted_dollars": float(rs[7]),
                "rule_codes": rcodes,
            }
            if bool(rs[3]):
                exoneration_cues.append(
                    {
                        "type": "resolved_reversal",
                        "summary": f"Entry paired with resolution/reversal ({rs[4] or 'paired'}); 0.05x discount applied.",
                    }
                )

    signals: list[dict[str, Any]] = []
    if "entry_risk_signals" in tables:
        for bucket, rcode, pts, expl, linked, aid in conn.execute(
            """
            SELECT bucket, rule_code, points, explanation, linked_entry, actor_id
            FROM entry_risk_signals
            WHERE entry_number = %s
            ORDER BY points DESC, rule_code
            """,
            (en,),
        ):
            rules_hit.add(str(rcode))
            signals.append(
                {
                    "bucket": str(bucket),
                    "rule_code": str(rcode),
                    "points": float(pts),
                    "explanation": str(expl),
                    "linked_entry": str(linked) if linked else None,
                    "actor_id": str(aid) if aid else None,
                }
            )

    findings: list[dict[str, Any]] = []
    if "findings" in tables:
        for code, sev, summ, aid, rref in conn.execute(
            """
            SELECT code, severity, summary, actor_id, record_ref
            FROM findings
            WHERE entry_number = %s
            ORDER BY code
            """,
            (en,),
        ):
            rules_hit.add(str(code))
            findings.append(
                {
                    "code": str(code),
                    "severity": str(sev),
                    "summary": str(summ),
                    "actor_id": str(aid) if aid else None,
                    "record_ref": str(rref) if rref else None,
                }
            )

    clusters: list[str] = []
    if "cluster_entries" in tables:
        clusters = [
            str(r[0])
            for r in conn.execute(
                "SELECT cluster_id FROM cluster_entries WHERE entry_number = %s ORDER BY cluster_id",
                (en,),
            )
        ]

    pbc_cache: dict[str, Any] = {"cached": False, "status": None, "document_ids": []}
    if "pbc_entry_cache" in tables:
        crow = conn.execute(
            "SELECT status, document_ids FROM pbc_entry_cache WHERE entry_number = %s",
            (en,),
        ).fetchone()
        if crow is not None:
            pbc_cache = {
                "cached": True,
                "status": str(crow[0]),
                "document_ids": [str(d) for d in (crow[1] or ())],
            }

    pbc_docs, pbc_actors = _fetch_pbc_docs_for_entries(conn, tables, [en])

    actor_ids = {
        a
        for a in (
            entry_dict["preparer_id"],
            entry_dict["approver_id"],
            *(s["actor_id"] for s in signals if s["actor_id"]),
            *(a["actor_id"] for a in pbc_actors if a["actor_id"]),
        )
        if a
    }
    sup_ids = {s for s in (entry_dict["matched_supplier_id"],) if s}
    pnorms = {str(row[17])} if row[17] else set()
    disclosures = _fetch_disclosures_matching(
        conn, tables, actor_ids=actor_ids, supplier_ids=sup_ids, party_norms=pnorms
    )
    for d in disclosures:
        exoneration_cues.append(
            {
                "type": "disclosure",
                "summary": (
                    f"Disclosed conflict by {d['employee_name']} ({d['person_id']}) "
                    f"for {d['supplier_name'] or d['supplier_id']}: {d['nature']}"
                ),
            }
        )

    # Check valid delegations for approver on posting date.
    delegations: list[dict[str, Any]] = []
    if "delegations" in tables and entry_dict["approver_id"]:
        for frm_id, frm_name, to_id, to_name, vf, vt, scope in conn.execute(
            """
            SELECT from_person_id, from_name, to_person_id, to_name, valid_from, valid_to, scope
            FROM delegations
            WHERE to_person_id = %s
            """,
            (entry_dict["approver_id"],),
        ):
            in_window = (vf is None or vf <= row[1]) and (vt is None or row[1] <= vt)
            d_rec = {
                "from_person_id": str(frm_id) if frm_id else None,
                "from_name": str(frm_name),
                "to_person_id": str(to_id) if to_id else None,
                "to_name": str(to_name),
                "valid_from": _json_safe(vf),
                "valid_to": _json_safe(vt),
                "scope": str(scope or ""),
                "covers_posting_date": in_window,
            }
            delegations.append(d_rec)
            if in_window:
                exoneration_cues.append(
                    {
                        "type": "delegation",
                        "summary": f"Active delegation from {frm_name} to {to_name} ({scope}) covering {entry_dict['posting_date']}.",
                    }
                )

    search_terms = {en, *(a for a in actor_ids), *(s for s in sup_ids)}
    if entry_dict["extracted_party"]:
        search_terms.add(entry_dict["extracted_party"])
    related_docs = _fetch_company_docs_for_terms(conn, tables, search_terms)

    return InspectionView(
        target=en,
        kind="journal_entry",
        attributes={
            "entry": entry_dict,
            "lines": lines,
            "risk_score": risk_score,
            "signals": signals,
            "rules_hit": sorted(rules_hit),
            "findings": findings,
            "clusters": clusters,
            "linked_entries": [en],
            "pbc_cache": pbc_cache,
            "pbc_documents": pbc_docs,
            "pbc_actors": pbc_actors,
            "actors": sorted(actor_ids),
            "company_records_context": {
                "disclosures": disclosures,
                "delegations": delegations,
                "company_documents": related_docs,
            },
            "exoneration_cues": exoneration_cues,
        },
    )


def _inspect_pbc_document(
    conn: Connection[Any], tables: set[str], target: str
) -> InspectionView | None:
    if "pbc_documents" not in tables:
        return None
    row = conn.execute(
        """
        SELECT document_id, entry_number, filename, content_type, sha256, local_path,
               kv_json, tables_json, raw_text, fetched_at
        FROM pbc_documents
        WHERE document_id = %s
        """,
        (target,),
    ).fetchone()
    if row is None:
        return None

    doc_id = str(row[0])
    primary_entry = str(row[1] or "")

    linked_entries = [primary_entry] if primary_entry else []
    if "pbc_entry_cache" in tables:
        for (en,) in conn.execute(
            """
            SELECT entry_number FROM pbc_entry_cache
            WHERE document_ids ? %s
            ORDER BY entry_number
            """,
            (doc_id,),
        ):
            if str(en) not in linked_entries:
                linked_entries.append(str(en))

    pbc_actors: list[dict[str, Any]] = []
    if "pbc_document_actors" in tables:
        for arow in conn.execute(
            """
            SELECT actor_id, actor_name, evidentiary_role, is_active_culpability,
                   evidence_excerpt, counterparty_id, counterparty_name, details_json
            FROM pbc_document_actors
            WHERE document_id = %s
            ORDER BY is_active_culpability DESC, actor_id, evidentiary_role
            """,
            (doc_id,),
        ):
            pbc_actors.append(
                {
                    "actor_id": str(arow[0]) if arow[0] else None,
                    "actor_name": str(arow[1] or ""),
                    "evidentiary_role": str(arow[2]),
                    "is_active_culpability": bool(arow[3]),
                    "evidence_excerpt": str(arow[4] or ""),
                    "counterparty_id": str(arow[5]) if arow[5] else None,
                    "counterparty_name": str(arow[6]) if arow[6] else None,
                    "details": _json_safe(arow[7] or {}),
                }
            )

    rules_hit: set[str] = set()
    exoneration_cues: list[dict[str, Any]] = []
    if linked_entries and "entry_risk_scores" in tables:
        for en, is_resolved, resolved_by, rcodes in conn.execute(
            """
            SELECT entry_number, is_resolved, resolved_by, rule_codes
            FROM entry_risk_scores
            WHERE entry_number = ANY(%s)
            """,
            (linked_entries,),
        ):
            rules_hit.update(str(c) for c in (rcodes or ()))
            if is_resolved:
                exoneration_cues.append(
                    {
                        "type": "resolved_reversal",
                        "summary": f"Linked entry {en} is resolved ({resolved_by or 'reversal'}).",
                    }
                )

    actor_ids = {a["actor_id"] for a in pbc_actors if a["actor_id"]}
    sup_ids = {a["counterparty_id"] for a in pbc_actors if a["counterparty_id"]}
    pnorms = {
        norm_entity_name(a["counterparty_name"])
        for a in pbc_actors
        if a["counterparty_name"]
    }
    disclosures = _fetch_disclosures_matching(
        conn, tables, actor_ids=actor_ids, supplier_ids=sup_ids, party_norms=pnorms
    )
    for d in disclosures:
        exoneration_cues.append(
            {
                "type": "disclosure",
                "summary": (
                    f"Disclosed conflict by {d['employee_name']} ({d['person_id']}) "
                    f"for {d['supplier_name'] or d['supplier_id']}: {d['nature']}"
                ),
            }
        )

    related_docs = _fetch_company_docs_for_terms(conn, tables, actor_ids | sup_ids)

    return InspectionView(
        target=doc_id,
        kind="pbc_document",
        attributes={
            "document_id": doc_id,
            "entry_number": primary_entry,
            "filename": str(row[2]),
            "content_type": str(row[3] or ""),
            "sha256": str(row[4]),
            "local_path": str(row[5] or ""),
            "fetched_at": _json_safe(row[9]),
            "kv": _json_safe(row[6] or {}),
            "tables": _json_safe(row[7] or []),
            "raw_text": str(row[8] or ""),
            "linked_entries": linked_entries,
            "rules_hit": sorted(rules_hit),
            "pbc_actors": pbc_actors,
            "pbc_documents": [
                {"document_id": doc_id, "entry_number": primary_entry, "filename": str(row[2])}
            ],
            "company_records_context": {
                "disclosures": disclosures,
                "company_documents": related_docs,
            },
            "exoneration_cues": exoneration_cues,
        },
    )


def _inspect_company_record(
    conn: Connection[Any], tables: set[str], target: str
) -> InspectionView | None:
    if "company_documents" in tables:
        row = conn.execute(
            """
            SELECT doc_path, doc_kind, subject_ids, title, kv_json, tables_json, raw_text
            FROM company_documents
            WHERE doc_path = %s
            """,
            (target,),
        ).fetchone()
        if row is not None:
            doc_path = str(row[0])
            doc_kind = str(row[1])
            raw_text = str(row[6] or "")
            subject_ids = [s.strip() for s in str(row[2] or "").split("|") if s.strip()]

            linked_entries = sorted(set(_ENTRY_REF_RE.findall(raw_text)))
            findings: list[dict[str, Any]] = []
            rules_hit: set[str] = set()
            if "findings" in tables:
                for code, sev, summ, en, aid in conn.execute(
                    """
                    SELECT code, severity, summary, entry_number, actor_id
                    FROM findings
                    WHERE record_ref = %s
                    """,
                    (doc_path,),
                ):
                    rules_hit.add(str(code))
                    if en and str(en) not in linked_entries:
                        linked_entries.append(str(en))
                    findings.append(
                        {
                            "code": str(code),
                            "severity": str(sev),
                            "summary": str(summ),
                            "entry_number": str(en) if en else None,
                            "actor_id": str(aid) if aid else None,
                        }
                    )

            pbc_docs, _ = _fetch_pbc_docs_for_entries(conn, tables, linked_entries)
            exoneration_cues: list[dict[str, Any]] = []
            if doc_kind == "board_resolution":
                exoneration_cues.append(
                    {
                        "type": "board_resolution",
                        "summary": f"Governance board resolution: {row[3]} ({doc_path}).",
                    }
                )

            return InspectionView(
                target=doc_path,
                kind="company_record",
                attributes={
                    "doc_path": doc_path,
                    "doc_kind": doc_kind,
                    "title": str(row[3] or ""),
                    "subject_ids": subject_ids,
                    "kv": _json_safe(row[4] or {}),
                    "tables": _json_safe(row[5] or []),
                    "raw_text": raw_text,
                    "linked_entries": linked_entries,
                    "rules_hit": sorted(rules_hit),
                    "findings": findings,
                    "pbc_documents": pbc_docs,
                    "company_records_context": {"doc_kind": doc_kind, "subject_ids": subject_ids},
                    "exoneration_cues": exoneration_cues,
                },
            )

    if "record_meta" in tables:
        mrow = conn.execute(
            """
            SELECT table_name, kind, source_path, title, subject_ids, preamble_json, row_count
            FROM record_meta
            WHERE source_path = %s OR table_name = %s
            ORDER BY table_name
            LIMIT 1
            """,
            (target, target),
        ).fetchone()
        if mrow is not None:
            tbl_name = str(mrow[0])
            source_path = str(mrow[2])
            sample_rows: list[dict[str, Any]] = []
            if tbl_name in tables:
                cur = conn.execute(
                    sql.SQL("SELECT * FROM {} LIMIT 5").format(sql.Identifier(tbl_name))
                )
                cols = [d.name for d in (cur.description or ())]
                for r in cur.fetchall():
                    sample_rows.append({c: _json_safe(v) for c, v in zip(cols, r, strict=True)})

            findings = []
            rules_hit = set()
            linked_entries = []
            if "findings" in tables:
                for code, sev, summ, en, aid in conn.execute(
                    """
                    SELECT code, severity, summary, entry_number, actor_id
                    FROM findings
                    WHERE record_ref = %s OR record_ref = %s
                    """,
                    (source_path, tbl_name),
                ):
                    rules_hit.add(str(code))
                    if en and str(en) not in linked_entries:
                        linked_entries.append(str(en))
                    findings.append(
                        {
                            "code": str(code),
                            "severity": str(sev),
                            "summary": str(summ),
                            "entry_number": str(en) if en else None,
                            "actor_id": str(aid) if aid else None,
                        }
                    )
            pbc_docs, _ = _fetch_pbc_docs_for_entries(conn, tables, linked_entries)
            exoneration_cues = []
            if str(mrow[1]) in {"disclosures", "delegations"}:
                exoneration_cues.append(
                    {
                        "type": str(mrow[1]),
                        "summary": f"Company governance record ({mrow[1]}): {source_path} ({mrow[6]} rows).",
                    }
                )
            return InspectionView(
                target=source_path,
                kind="company_record",
                attributes={
                    "source_path": source_path,
                    "table_name": tbl_name,
                    "kind": str(mrow[1]),
                    "title": str(mrow[3] or ""),
                    "subject_ids": [s.strip() for s in str(mrow[4] or "").split("|") if s.strip()],
                    "preamble": _json_safe(mrow[5] or {}),
                    "row_count": int(mrow[6] or 0),
                    "sample_rows": sample_rows,
                    "linked_entries": linked_entries,
                    "rules_hit": sorted(rules_hit),
                    "findings": findings,
                    "pbc_documents": pbc_docs,
                    "company_records_context": {"table_name": tbl_name, "kind": str(mrow[1])},
                    "exoneration_cues": exoneration_cues,
                },
            )
    return None


def _inspect_cluster(
    conn: Connection[Any], tables: set[str], target: str
) -> InspectionView | None:
    if "hypothesis_clusters" not in tables:
        return None
    row = conn.execute(
        """
        SELECT cluster_id, kind, title, score, entry_numbers, candidate_actor_ids,
               sample_entry_numbers, rationale
        FROM hypothesis_clusters
        WHERE cluster_id = %s OR upper(cluster_id) = upper(%s)
        LIMIT 1
        """,
        (target, target),
    ).fetchone()
    if row is None:
        return None

    cid = str(row[0])
    entry_numbers = [str(e) for e in (row[4] or ())]
    candidate_ids = [str(a) for a in (row[5] or ())]
    sample_entries = [str(e) for e in (row[6] or ())]

    cached_set: set[str] = set()
    if entry_numbers and "pbc_entry_cache" in tables:
        cached_set = {
            str(r[0])
            for r in conn.execute(
                "SELECT entry_number FROM pbc_entry_cache WHERE entry_number = ANY(%s)",
                (entry_numbers,),
            )
        }
    cached_entry_numbers = [e for e in entry_numbers if e in cached_set]
    net_new_sample = sum(1 for e in sample_entries if e not in cached_set)

    pbc_docs, pbc_actors = _fetch_pbc_docs_for_entries(conn, tables, entry_numbers)
    for pa in pbc_actors:
        if pa["actor_id"] and pa["actor_id"] not in candidate_ids:
            candidate_ids.insert(0, pa["actor_id"])

    rules_hit: set[str] = set()
    entry_details: list[dict[str, Any]] = []
    if entry_numbers:
        scores_map: dict[str, tuple[float, bool, list[str]]] = {}
        if "entry_risk_scores" in tables:
            for en, sc, res, rcodes in conn.execute(
                """
                SELECT entry_number, final_score, is_resolved, rule_codes
                FROM entry_risk_scores
                WHERE entry_number = ANY(%s)
                """,
                (entry_numbers,),
            ):
                rc = [str(c) for c in (rcodes or ())]
                rules_hit.update(rc)
                scores_map[str(en)] = (float(sc), bool(res), rc)

        for en, pdate, src, amt, memo, prep, app in conn.execute(
            """
            SELECT entry_number, posting_date, source, total_debit_cents, memo, preparer_id, approver_id
            FROM journal_entries
            WHERE entry_number = ANY(%s)
            """,
            (entry_numbers,),
        ):
            en_s = str(en)
            sc, is_res, rc = scores_map.get(en_s, (0.0, False, []))
            entry_details.append(
                {
                    "entry_number": en_s,
                    "posting_date": _json_safe(pdate),
                    "source": str(src),
                    "amount_cents": int(amt),
                    "memo": str(memo or ""),
                    "preparer_id": str(prep) if prep else None,
                    "approver_id": str(app) if app else None,
                    "final_score": sc,
                    "is_resolved": is_res,
                    "rule_codes": rc,
                    "pbc_cached": en_s in cached_set,
                }
            )
        entry_details.sort(key=lambda d: (-float(d["final_score"]), d["entry_number"]))

    candidate_actors: list[dict[str, Any]] = []
    exoneration_cues: list[dict[str, Any]] = []
    if candidate_ids and "actor_suspects" in tables:
        for aid, name, role, sc, tier, trap, decl, pbc_cnt in conn.execute(
            """
            SELECT actor_id, name, role_code, score, confidence_tier,
                   preparer_trap_likely, declared_interest, pbc_documents_linked
            FROM actor_suspects
            WHERE actor_id = ANY(%s)
            ORDER BY score DESC, actor_id ASC
            """,
            (candidate_ids,),
        ):
            candidate_actors.append(
                {
                    "actor_id": str(aid),
                    "name": str(name),
                    "role_code": role,
                    "score": float(sc),
                    "confidence_tier": str(tier),
                    "preparer_trap_likely": bool(trap),
                    "declared_interest": bool(decl),
                    "pbc_documents_linked": int(pbc_cnt or 0),
                }
            )
            if bool(trap):
                exoneration_cues.append(
                    {
                        "type": "preparer_trap",
                        "summary": f"{name} ({aid}) is flagged as a likely passive clerical Preparer Trap.",
                    }
                )

    disclosures = _fetch_disclosures_matching(conn, tables, actor_ids=set(candidate_ids))
    for d in disclosures:
        exoneration_cues.append(
            {
                "type": "disclosure",
                "summary": (
                    f"Disclosed conflict by {d['employee_name']} ({d['person_id']}) "
                    f"for {d['supplier_name'] or d['supplier_id']}."
                ),
            }
        )

    return InspectionView(
        target=cid,
        kind="cluster",
        attributes={
            "cluster_id": cid,
            "kind": str(row[1]),
            "title": str(row[2]),
            "score": float(row[3]),
            "rationale": str(row[7] or ""),
            "linked_entries": entry_numbers,
            "entries": entry_details,
            "sample_entry_numbers": sample_entries,
            "cached_entry_numbers": cached_entry_numbers,
            "net_new_unit_cost": net_new_sample,
            "candidate_actors": candidate_actors,
            "rules_hit": sorted(rules_hit),
            "pbc_documents": pbc_docs,
            "pbc_actors": pbc_actors,
            "company_records_context": {"disclosures": disclosures},
            "exoneration_cues": exoneration_cues,
        },
    )


def _inspect_actor(
    conn: Connection[Any], tables: set[str], target: str
) -> InspectionView | None:
    if "staff" not in tables:
        return None
    cleaned = target.strip()
    row = conn.execute(
        """
        SELECT person_id, employee_no, name, norm_name, title, role_code,
               department, site, manager_raw, manager_person_id
        FROM staff
        WHERE lower(person_id) = lower(%s) OR lower(employee_no) = lower(%s)
        LIMIT 1
        """,
        (cleaned, cleaned),
    ).fetchone()
    if row is None:
        wnorm = _words(cleaned)
        if wnorm:
            matches = conn.execute(
                """
                SELECT person_id, employee_no, name, norm_name, title, role_code,
                       department, site, manager_raw, manager_person_id
                FROM staff
                WHERE lower(name) = lower(%s) OR lower(norm_name) = %s
                """,
                (cleaned, wnorm),
            ).fetchall()
            if len(matches) == 1:
                row = matches[0]
    if row is None:
        return None

    pid = str(row[0])
    emp_no = str(row[1] or "")
    name = str(row[2] or "")
    role_code = str(row[5] or "")
    actor_info = {
        "person_id": pid,
        "employee_no": emp_no,
        "name": name,
        "title": str(row[4] or ""),
        "role_code": role_code,
        "department": str(row[6] or ""),
        "site": str(row[7] or ""),
        "manager_raw": str(row[8] or ""),
        "manager_person_id": str(row[9]) if row[9] else None,
    }

    authority: dict[str, Any] | None = None
    if "authority_limits" in tables:
        arow = conn.execute(
            """
            SELECT role_code, title, approval_limit_cents, is_unlimited, scope
            FROM authority_limits
            WHERE lower(role_code) = lower(%s)
            """,
            (role_code,),
        ).fetchone()
        if arow is not None:
            authority = {
                "role_code": str(arow[0]),
                "title": str(arow[1]),
                "approval_limit_cents": int(arow[2]) if arow[2] is not None else None,
                "is_unlimited": bool(arow[3]),
                "scope": str(arow[4] or ""),
            }

    access_rights: list[str] = []
    if "access_rights" in tables:
        access_rights = [
            str(r[0])
            for r in conn.execute(
                "SELECT right_name FROM access_rights WHERE lower(role_code) = lower(%s) ORDER BY right_name",
                (role_code,),
            )
        ]

    suspect_summary: dict[str, Any] | None = None
    exoneration_cues: list[dict[str, Any]] = []
    rules_hit: set[str] = set()
    if "actor_suspects" in tables:
        srow = conn.execute(
            """
            SELECT score, confidence_tier, preparer_trap_likely, declared_interest,
                   pbc_documents_linked, flagged_entries_count, total_ledger_entries,
                   distinct_counterparties, top_counterparty, top_counterparty_share,
                   distinct_rules, sample_entries
            FROM actor_suspects
            WHERE actor_id = %s
            """,
            (pid,),
        ).fetchone()
        if srow is not None:
            drules = [str(r) for r in (srow[10] or ())]
            rules_hit.update(drules)
            suspect_summary = {
                "score": float(srow[0]),
                "confidence_tier": str(srow[1]),
                "preparer_trap_likely": bool(srow[2]),
                "declared_interest": bool(srow[3]),
                "pbc_documents_linked": int(srow[4] or 0),
                "flagged_entries_count": int(srow[5] or 0),
                "total_ledger_entries": int(srow[6] or 0),
                "distinct_counterparties": int(srow[7] or 0),
                "top_counterparty": srow[8],
                "top_counterparty_share": float(srow[9] or 0.0),
                "distinct_rules": drules,
                "sample_entries": [str(e) for e in (srow[11] or ())],
            }
            if bool(srow[2]):
                exoneration_cues.append(
                    {
                        "type": "preparer_trap",
                        "summary": (
                            f"{name} ({pid}) is flagged as a likely passive clerical Preparer Trap "
                            f"({srow[6]} total ledger entries across {srow[7]} counterparties)."
                        ),
                    }
                )

    # PBC documents linked to this actor via pbc_document_actors.
    pbc_documents: list[dict[str, Any]] = []
    pbc_entry_nos: set[str] = set()
    if "pbc_document_actors" in tables and "pbc_documents" in tables:
        for doc_id, en, fn, role, is_active, excerpt, cp_id, cp_name, details in conn.execute(
            """
            SELECT a.document_id, a.entry_number, d.filename, a.evidentiary_role,
                   a.is_active_culpability, a.evidence_excerpt, a.counterparty_id,
                   a.counterparty_name, a.details_json
            FROM pbc_document_actors a
            JOIN pbc_documents d ON d.document_id = a.document_id
            WHERE a.actor_id = %s
            ORDER BY a.is_active_culpability DESC, a.document_id, a.evidentiary_role
            """,
            (pid,),
        ):
            if en:
                pbc_entry_nos.add(str(en))
            pbc_documents.append(
                {
                    "document_id": str(doc_id),
                    "entry_number": str(en or ""),
                    "filename": str(fn or ""),
                    "evidentiary_role": str(role),
                    "is_active_culpability": bool(is_active),
                    "evidence_excerpt": str(excerpt or ""),
                    "counterparty_id": str(cp_id) if cp_id else None,
                    "counterparty_name": str(cp_name) if cp_name else None,
                    "details": _json_safe(details or {}),
                }
            )

    # Linked entries from ledger (preparer/approver/claimant/sales_rep) + PBC links.
    linked_entries_map: dict[str, dict[str, Any]] = {}
    if "entry_risk_scores" in tables:
        ledger_rows = conn.execute(
            """
            SELECT je.entry_number, je.posting_date, je.source, je.total_debit_cents,
                   je.memo, je.preparer_id, je.approver_id, je.extracted_party,
                   COALESCE(rs.final_score, 0), COALESCE(rs.is_resolved, FALSE),
                   COALESCE(rs.rule_codes, '{}'::text[])
            FROM journal_entries je
            LEFT JOIN entry_risk_scores rs ON rs.entry_number = je.entry_number
            WHERE je.preparer_id = %s
               OR je.approver_id = %s
               OR je.extracted_emp_no = %s
               OR je.extracted_sr_no = %s
               OR je.entry_number = ANY(%s)
            ORDER BY COALESCE(rs.final_score, 0) DESC, je.total_debit_cents DESC, je.entry_number ASC
            LIMIT 25
            """,
            (pid, pid, emp_no, emp_no, sorted(pbc_entry_nos)),
        ).fetchall()
    else:
        ledger_rows = conn.execute(
            """
            SELECT je.entry_number, je.posting_date, je.source, je.total_debit_cents,
                   je.memo, je.preparer_id, je.approver_id, je.extracted_party,
                   0, FALSE, ARRAY[]::text[]
            FROM journal_entries je
            WHERE je.preparer_id = %s
               OR je.approver_id = %s
               OR je.extracted_emp_no = %s
               OR je.extracted_sr_no = %s
               OR je.entry_number = ANY(%s)
            ORDER BY je.total_debit_cents DESC, je.entry_number ASC
            LIMIT 25
            """,
            (pid, pid, emp_no, emp_no, sorted(pbc_entry_nos)),
        ).fetchall()
    for en, pdate, src, amt, memo, prep, app, party, sc, is_res, rcodes in ledger_rows:
        en_s = str(en)
        rc = [str(c) for c in (rcodes or ())]
        rules_hit.update(rc)
        roles_in_entry: list[str] = []
        if prep == pid:
            roles_in_entry.append("preparer")
        if app == pid:
            roles_in_entry.append("approver")
        if en_s in pbc_entry_nos:
            roles_in_entry.append("pbc_linked")
        linked_entries_map[en_s] = {
            "entry_number": en_s,
            "posting_date": _json_safe(pdate),
            "source": str(src),
            "amount_cents": int(amt),
            "memo": str(memo or ""),
            "counterparty": str(party) if party else None,
            "roles": roles_in_entry,
            "final_score": float(sc),
            "is_resolved": bool(is_res),
            "rule_codes": rc,
        }

    findings: list[dict[str, Any]] = []
    if "findings" in tables:
        for code, sev, summ, en, rref in conn.execute(
            """
            SELECT code, severity, summary, entry_number, record_ref
            FROM findings
            WHERE actor_id = %s
            ORDER BY code, entry_number
            LIMIT 30
            """,
            (pid,),
        ):
            rules_hit.add(str(code))
            findings.append(
                {
                    "code": str(code),
                    "severity": str(sev),
                    "summary": str(summ),
                    "entry_number": str(en) if en else None,
                    "record_ref": str(rref) if rref else None,
                }
            )

    clusters: list[str] = []
    if "hypothesis_clusters" in tables:
        clusters = [
            str(r[0])
            for r in conn.execute(
                """
                SELECT cluster_id FROM hypothesis_clusters
                WHERE %s = ANY(candidate_actor_ids)
                   OR entry_numbers && %s::text[]
                ORDER BY score DESC, cluster_id ASC
                """,
                (pid, sorted(pbc_entry_nos)),
            )
        ]

    delegations_given: list[dict[str, Any]] = []
    delegations_received: list[dict[str, Any]] = []
    if "delegations" in tables:
        for frm_id, frm_name, to_id, to_name, vf, vt, scope in conn.execute(
            """
            SELECT from_person_id, from_name, to_person_id, to_name, valid_from, valid_to, scope
            FROM delegations
            WHERE from_person_id = %s OR to_person_id = %s
            """,
            (pid, pid),
        ):
            item = {
                "from_person_id": str(frm_id) if frm_id else None,
                "from_name": str(frm_name),
                "to_person_id": str(to_id) if to_id else None,
                "to_name": str(to_name),
                "valid_from": _json_safe(vf),
                "valid_to": _json_safe(vt),
                "scope": str(scope or ""),
            }
            if str(frm_id) == pid:
                delegations_given.append(item)
            if str(to_id) == pid:
                delegations_received.append(item)
                exoneration_cues.append(
                    {
                        "type": "delegation",
                        "summary": f"Received delegation from {frm_name} ({vf} to {vt}, scope: {scope}).",
                    }
                )

    disclosures = _fetch_disclosures_matching(conn, tables, actor_ids={pid})
    for d in disclosures:
        exoneration_cues.append(
            {
                "type": "disclosure",
                "summary": (
                    f"Filed conflict disclosure on {d['filed_on']} for "
                    f"{d['supplier_name'] or d['supplier_id']}: {d['nature']}"
                ),
            }
        )

    related_docs = _fetch_company_docs_for_terms(conn, tables, {pid, name})
    for doc in related_docs:
        if doc["doc_kind"] == "board_resolution":
            exoneration_cues.append(
                {
                    "type": "board_resolution",
                    "summary": f"Referenced in board resolution {doc['doc_path']} ({doc['title']}).",
                }
            )

    return InspectionView(
        target=pid,
        kind="actor",
        attributes={
            "actor": actor_info,
            "authority": authority,
            "access_rights": access_rights,
            "suspect_summary": suspect_summary,
            "linked_entries": list(linked_entries_map.values()),
            "rules_hit": sorted(rules_hit),
            "findings": findings,
            "clusters": clusters,
            "pbc_documents": pbc_documents,
            "company_records_context": {
                "delegations_given": delegations_given,
                "delegations_received": delegations_received,
                "disclosures": disclosures,
                "company_documents": related_docs,
            },
            "exoneration_cues": exoneration_cues,
        },
    )


def _inspect_counterparty(
    conn: Connection[Any], tables: set[str], target: str
) -> InspectionView | None:
    cleaned = target.strip()
    tnorm = norm_entity_name(cleaned)

    cp_type: str | None = None
    resolved_target = cleaned
    master_record: dict[str, Any] | None = None
    match_col: str | None = None
    match_val: str | None = None
    party_name = cleaned

    if "suppliers" in tables:
        srow = conn.execute(
            """
            SELECT supplier_id, name, norm_name, category, city
            FROM suppliers
            WHERE lower(supplier_id) = lower(%s) OR lower(name) = lower(%s) OR norm_name = %s
            LIMIT 1
            """,
            (cleaned, cleaned, tnorm),
        ).fetchone()
        if srow is not None:
            cp_type = "supplier"
            resolved_target = str(srow[0])
            party_name = str(srow[1])
            master_record = {
                "supplier_id": str(srow[0]),
                "name": str(srow[1]),
                "category": str(srow[3] or ""),
                "city": str(srow[4] or ""),
            }
            match_col = "matched_supplier_id"
            match_val = str(srow[0])

    if cp_type is None and "customers" in tables:
        crow = conn.execute(
            """
            SELECT customer_id, name, norm_name, city
            FROM customers
            WHERE lower(customer_id) = lower(%s) OR lower(name) = lower(%s) OR norm_name = %s
            LIMIT 1
            """,
            (cleaned, cleaned, tnorm),
        ).fetchone()
        if crow is not None:
            cp_type = "customer"
            resolved_target = str(crow[0])
            party_name = str(crow[1])
            master_record = {
                "customer_id": str(crow[0]),
                "name": str(crow[1]),
                "city": str(crow[3] or ""),
            }
            match_col = "matched_customer_id"
            match_val = str(crow[0])

    if cp_type is None and tnorm:
        erow = conn.execute(
            """
            SELECT extracted_party, extracted_party_norm
            FROM journal_entries
            WHERE lower(extracted_party) = lower(%s) OR extracted_party_norm = %s
            LIMIT 1
            """,
            (cleaned, tnorm),
        ).fetchone()
        if erow is not None:
            cp_type = "off_master"
            party_name = str(erow[0] or cleaned)
            resolved_target = party_name
            match_col = "extracted_party_norm"
            match_val = str(erow[1] or tnorm)

    if cp_type is None or match_col is None or match_val is None:
        return None

    agg = conn.execute(
        sql.SQL(
            """
            SELECT COUNT(*), COALESCE(SUM(total_debit_cents), 0),
                   MIN(posting_date), MAX(posting_date),
                   ARRAY_AGG(DISTINCT source ORDER BY source)
            FROM journal_entries
            WHERE {} = %s
            """
        ).format(sql.Identifier(match_col)),
        (match_val,),
    ).fetchone()
    ledger_summary = {
        "entry_count": int(agg[0]) if agg else 0,
        "total_debit_cents": int(agg[1]) if agg else 0,
        "first_date": _json_safe(agg[2]) if agg else None,
        "last_date": _json_safe(agg[3]) if agg else None,
        "sources": list(agg[4] or ()) if agg else [],
    }

    if "entry_risk_scores" in tables:
        entry_rows = conn.execute(
            sql.SQL(
                """
                SELECT je.entry_number, je.posting_date, je.source, je.total_debit_cents,
                       je.memo, je.preparer_id, je.approver_id,
                       COALESCE(rs.final_score, 0), COALESCE(rs.is_resolved, FALSE),
                       COALESCE(rs.rule_codes, ARRAY[]::text[])
                FROM journal_entries je
                LEFT JOIN entry_risk_scores rs ON rs.entry_number = je.entry_number
                WHERE je.{} = %s
                ORDER BY COALESCE(rs.final_score, 0) DESC, je.total_debit_cents DESC, je.entry_number ASC
                LIMIT 25
                """
            ).format(sql.Identifier(match_col)),
            (match_val,),
        ).fetchall()
    else:
        entry_rows = conn.execute(
            sql.SQL(
                """
                SELECT je.entry_number, je.posting_date, je.source, je.total_debit_cents,
                       je.memo, je.preparer_id, je.approver_id,
                       0, FALSE, ARRAY[]::text[]
                FROM journal_entries je
                WHERE je.{} = %s
                ORDER BY je.total_debit_cents DESC, je.entry_number ASC
                LIMIT 25
                """
            ).format(sql.Identifier(match_col)),
            (match_val,),
        ).fetchall()

    linked_entries: list[dict[str, Any]] = []
    entry_nos: list[str] = []
    rules_hit: set[str] = set()
    for en, pdate, src, amt, memo, prep, app, sc, is_res, rcodes in entry_rows:
        en_s = str(en)
        entry_nos.append(en_s)
        rc = [str(c) for c in (rcodes or ())]
        rules_hit.update(rc)
        linked_entries.append(
            {
                "entry_number": en_s,
                "posting_date": _json_safe(pdate),
                "source": str(src),
                "amount_cents": int(amt),
                "memo": str(memo or ""),
                "preparer_id": str(prep) if prep else None,
                "approver_id": str(app) if app else None,
                "final_score": float(sc),
                "is_resolved": bool(is_res),
                "rule_codes": rc,
            }
        )

    pbc_docs, pbc_actors = _fetch_pbc_docs_for_entries(conn, tables, entry_nos)

    findings: list[dict[str, Any]] = []
    if entry_nos and "findings" in tables:
        for code, sev, summ, en, aid in conn.execute(
            """
            SELECT code, severity, summary, entry_number, actor_id
            FROM findings
            WHERE entry_number = ANY(%s)
            ORDER BY code, entry_number
            LIMIT 30
            """,
            (entry_nos,),
        ):
            rules_hit.add(str(code))
            findings.append(
                {
                    "code": str(code),
                    "severity": str(sev),
                    "summary": str(summ),
                    "entry_number": str(en) if en else None,
                    "actor_id": str(aid) if aid else None,
                }
            )

    clusters: list[str] = []
    if entry_nos and "cluster_entries" in tables:
        clusters = [
            str(r[0])
            for r in conn.execute(
                """
                SELECT DISTINCT cluster_id FROM cluster_entries
                WHERE entry_number = ANY(%s)
                ORDER BY cluster_id
                """,
                (entry_nos,),
            )
        ]

    sup_ids = {resolved_target} if cp_type == "supplier" else set()
    pnorms = {norm_entity_name(party_name)} if party_name else set()
    disclosures = _fetch_disclosures_matching(
        conn, tables, supplier_ids=sup_ids, party_norms=pnorms
    )
    exoneration_cues: list[dict[str, Any]] = [
        {
            "type": "disclosure",
            "summary": (
                f"Disclosed conflict by {d['employee_name']} ({d['person_id']}) "
                f"for {d['supplier_name'] or d['supplier_id']}: {d['nature']}"
            ),
        }
        for d in disclosures
    ]
    related_docs = _fetch_company_docs_for_terms(conn, tables, {resolved_target, party_name})

    return InspectionView(
        target=resolved_target,
        kind="counterparty",
        attributes={
            "counterparty_type": cp_type,
            "name": party_name,
            "is_off_master": cp_type == "off_master",
            "master_record": master_record,
            "ledger_summary": ledger_summary,
            "linked_entries": linked_entries,
            "rules_hit": sorted(rules_hit),
            "findings": findings,
            "clusters": clusters,
            "pbc_documents": pbc_docs,
            "pbc_actors": pbc_actors,
            "company_records_context": {
                "disclosures": disclosures,
                "company_documents": related_docs,
            },
            "exoneration_cues": exoneration_cues,
        },
    )


def inspect_target(conn: Connection[Any], schema_name: str, target: str) -> InspectionView:
    """Resolve and inspect an Actor, Counterparty, Cluster, Journal Entry, Company Record, or PBC Document."""
    cleaned = target.strip()
    if not cleaned:
        raise ValueError("Target identifier or path is required for inspect.")
    tables = _require_ingested(conn, schema_name)

    resolvers = (
        _inspect_journal_entry,
        _inspect_pbc_document,
        _inspect_company_record,
        _inspect_cluster,
        _inspect_actor,
        _inspect_counterparty,
    )
    for resolver in resolvers:
        view = resolver(conn, tables, cleaned)
        if view is not None:
            return view

    raise ValueError(
        f"Could not resolve inspection target {cleaned!r} in dataset {schema_name!r} "
        "(checked journal_entry, pbc_document, company_record, cluster, actor, and counterparty)."
    )
