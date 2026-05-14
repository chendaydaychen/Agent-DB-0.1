#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Minimal Tree-DB evaluation bridge for the official VitaBench dataset.

Dataset source:
  https://huggingface.co/datasets/meituan-longcat/VitaBench
Pinned dataset commit used during implementation:
  5ca6848c215cdffd5ef9bc704ddcb62ed74696f0
"""
import argparse
import copy
import csv
import json
import random
import socket
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple


QUESTION_KEYS = ("question", "instruction", "prompt", "task", "user_request", "user_query", "instructions")
MESSAGE_KEYS = ("message_history", "conversation", "messages", "dialogue", "trajectory")
TOOL_KEYS = ("tools", "toolkits", "apis")
VALUE_LIMIT = 900
DEFAULT_MANIFEST = Path(__file__).with_name("vitabench_cases.json")
CONNECT_TIMEOUT = 3.0
SOCKET_TIMEOUT = 5.0


class EvalError(RuntimeError):
    pass


class CaseSpec(object):
    def __init__(self, case_id: str, task_id: str, domain: str, scenario: str, branch_count: int, max_retries: int):
        self.case_id = case_id
        self.task_id = task_id
        self.domain = domain
        self.scenario = scenario
        self.branch_count = branch_count
        self.max_retries = max_retries


class TaskRecord(object):
    def __init__(
        self,
        case: CaseSpec,
        source_path: Path,
        source_record: Dict[str, Any],
        question: str,
        context: str,
        constraints: str,
        evidence: str,
        domain: str,
        gold_answer: str,
        candidates: List[str],
        requested_branch_count: int,
        branch_count: int,
    ):
        self.case = case
        self.source_path = source_path
        self.source_record = source_record
        self.question = question
        self.context = context
        self.constraints = constraints
        self.evidence = evidence
        self.domain = domain
        self.gold_answer = gold_answer
        self.candidates = candidates
        self.requested_branch_count = requested_branch_count
        self.branch_count = branch_count


class RunStats(object):
    def __init__(self, mode: str, case_id: str, task_id: str, scenario: str, run_id: str):
        self.mode = mode
        self.case_id = case_id
        self.task_id = task_id
        self.scenario = scenario
        self.run_id = run_id
        self.success = False
        self.attempts = 0
        self.tx_commits = 0
        self.tx_aborts = 0
        self.retries = 0
        self.probe_txns = 0
        self.intentional_aborts = 0
        self.winner_branch_id = None
        self.final_answer = ""
        self.expected_answer = ""
        self.conflict_injected = False
        self.error = ""
        self.latency_ms = 0.0
        self.decision_latency_ms = 0.0
        self.fetch_latency_ms = 0.0
        self.probe_latency_ms = 0.0
        self.final_txn_latency_ms = 0.0
        self.tree_root_read_ms = 0.0
        self.tree_branch_ms = 0.0
        self.tree_winner_select_ms = 0.0
        self.tree_winner_refresh_ms = 0.0
        self.tree_commit_ms = 0.0


def normalize(resp: str) -> str:
    return resp.strip()


def is_ok(resp: str) -> bool:
    txt = normalize(resp).upper()
    return txt.startswith("OK") or txt.startswith("VALUE") or txt.startswith("FOUND")


def is_abort(resp: str) -> bool:
    return "ABORT" in normalize(resp).upper()


def parse_branch_id_from_resp(resp: str) -> Optional[int]:
    txt = normalize(resp)
    parts = txt.split()
    for idx, token in enumerate(parts):
        if token.upper() == "BRANCH" and idx + 1 < len(parts):
            try:
                return int(parts[idx + 1])
            except Exception:
                return None
    return None


class SessionClient(object):
    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port
        self.sock = None
        self.buf = b""

    def _readline(self) -> str:
        while b"\n" not in self.buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("server closed connection")
            self.buf += chunk
        line, self.buf = self.buf.split(b"\n", 1)
        return line.decode("utf-8", errors="replace")

    def connect(self) -> None:
        self.sock = socket.create_connection((self.host, self.port), timeout=CONNECT_TIMEOUT)
        self.sock.settimeout(SOCKET_TIMEOUT)
        try:
            self._readline().strip()
        except socket.timeout:
            pass

    def close(self) -> None:
        if self.sock is not None:
            try:
                self.sock.close()
            except Exception:
                pass
            self.sock = None
            self.buf = b""

    def request(self, cmd: str) -> str:
        if self.sock is None:
            raise RuntimeError("not connected")
        self.sock.sendall(cmd.encode("utf-8"))
        return self._readline()


def cmd_start() -> str:
    return "START\n"


def cmd_get(key: str) -> str:
    return "GET {}\n".format(key)


def cmd_put(key: str, value: str) -> str:
    return "PUT {} {}\n".format(key, value)


def cmd_commit() -> str:
    return "COMMIT\n"


def cmd_abort() -> str:
    return "ABORT\n"


def cmd_tstart() -> str:
    return "TSTART\n"


def cmd_tbranch(parent_branch_id: int) -> str:
    return "TBRANCH {}\n".format(parent_branch_id)


def cmd_tget(branch_id: int, key: str) -> str:
    return "TGET {} {}\n".format(branch_id, key)


def cmd_tgets(branch_id: int, key: str) -> str:
    return "TGETS {} {}\n".format(branch_id, key)


def cmd_tput(branch_id: int, key: str, value: str) -> str:
    return "TPUT {} {} {}\n".format(branch_id, key, value)


def cmd_twinner(branch_id: int) -> str:
    return "TWINNER {}\n".format(branch_id)


def cmd_tcommit() -> str:
    return "TCOMMIT\n"


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"))


def collapse_ws(value: str) -> str:
    return " ".join(value.split())


def safe_store_value(value: Any, limit: int = VALUE_LIMIT) -> str:
    if isinstance(value, str):
        text = collapse_ws(value)
    else:
        text = collapse_ws(canonical_json(value))
    if len(text) <= limit:
        return text
    return text[: limit - 3] + "..."


def safe_cli_text(value: Any) -> str:
    if isinstance(value, str):
        return value.encode("ascii", "backslashreplace").decode("ascii")
    return canonical_json(value)


def load_json(path: Path) -> Any:
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def pick_first(record: Dict[str, Any], keys: Iterable[str]) -> Any:
    for key in keys:
        if key in record and record[key] not in (None, ""):
            return record[key]
    return None


def compact_profile(record: Dict[str, Any]) -> str:
    scenario = record.get("user_scenario") or {}
    profile = scenario.get("user_profile") if isinstance(scenario, dict) else {}
    return safe_store_value(profile)


def compact_constraints(record: Dict[str, Any]) -> str:
    criteria = record.get("evaluation_criteria") or {}
    states = criteria.get("expected_states") or []
    rubrics: List[str] = []
    for state in states[:1]:
        rubrics.extend(state.get("state_rubrics") or [])
    return safe_store_value(" | ".join(collapse_ws(item) for item in rubrics[:8]))


def compact_evidence(record: Dict[str, Any]) -> str:
    criteria = record.get("evaluation_criteria") or {}
    states = criteria.get("expected_states") or []
    order = {}
    if states:
        required = states[0].get("required_orders") or []
        if required:
            first = required[0]
            order = {
                "store_id": first.get("store_id"),
                "status": first.get("status"),
                "total_price": first.get("total_price"),
                "note": first.get("note"),
                "products": first.get("products"),
            }
    messages = pick_first(record, MESSAGE_KEYS) or []
    evidence = {
        "message_history": messages,
        "order_summary": order,
    }
    return safe_store_value(evidence)


def extract_question(record: Dict[str, Any]) -> str:
    question = pick_first(record, QUESTION_KEYS)
    if not isinstance(question, str) or not collapse_ws(question):
        raise EvalError("task record has no usable single-turn question/instructions field")
    return safe_store_value(question)


def is_supported_record(record: Dict[str, Any], domain: str) -> bool:
    if str(record.get("domain", "")).strip().lower() != domain.lower():
        return False
    tools = pick_first(record, TOOL_KEYS)
    if isinstance(tools, list) and tools:
        return False
    conversation = pick_first(record, MESSAGE_KEYS)
    if isinstance(conversation, list) and len(conversation) > 1:
        return False
    if not isinstance(extract_question(record), str):
        return False
    criteria = record.get("evaluation_criteria") or {}
    states = criteria.get("expected_states") or []
    if len(states) != 1:
        return False
    required_orders = states[0].get("required_orders") or []
    optional_orders = states[0].get("optional_orders") or []
    if len(required_orders) != 1 or optional_orders:
        return False
    return True


def build_gold_answer(record: Dict[str, Any]) -> str:
    criteria = record.get("evaluation_criteria") or {}
    states = criteria.get("expected_states") or []
    required_orders = states[0].get("required_orders") or []
    return canonical_json(required_orders)


def mutate_candidate_drop_note(gold_orders: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    candidate = copy.deepcopy(gold_orders)
    if candidate and isinstance(candidate[0], dict):
        order = candidate[0]
        if order.get("note"):
            order["note"] = ""
        elif order.get("products"):
            first_product = order["products"][0]
            if isinstance(first_product, dict) and first_product.get("attributes"):
                first_product["attributes"] = ""
            else:
                order["status"] = "draft"
        else:
            order["status"] = "draft"
    return candidate


def mutate_candidate_total_price(gold_orders: List[Dict[str, Any]], delta: int) -> List[Dict[str, Any]]:
    candidate = copy.deepcopy(gold_orders)
    if candidate and isinstance(candidate[0], dict):
        order = candidate[0]
        total_price = order.get("total_price")
        if isinstance(total_price, (int, float)):
            order["total_price"] = total_price + delta
        else:
            order["status"] = "cancelled"
    return candidate


def mutate_candidate_status(gold_orders: List[Dict[str, Any]], status: str) -> List[Dict[str, Any]]:
    candidate = copy.deepcopy(gold_orders)
    if candidate and isinstance(candidate[0], dict):
        candidate[0]["status"] = status
    return candidate


def mutate_candidate_store(gold_orders: List[Dict[str, Any]], delta: int) -> List[Dict[str, Any]]:
    candidate = copy.deepcopy(gold_orders)
    if candidate and isinstance(candidate[0], dict):
        order = candidate[0]
        store_id = order.get("store_id")
        if isinstance(store_id, int):
            order["store_id"] = store_id + delta
        elif isinstance(store_id, str) and store_id:
            order["store_id"] = "{}_alt{}".format(store_id, delta)
        else:
            order["status"] = "draft"
    return candidate


def mutate_candidate_product_quantity(gold_orders: List[Dict[str, Any]], delta: int) -> List[Dict[str, Any]]:
    candidate = copy.deepcopy(gold_orders)
    if candidate and isinstance(candidate[0], dict):
        products = candidate[0].get("products") or []
        if products and isinstance(products[0], dict):
            quantity = products[0].get("quantity")
            if isinstance(quantity, int):
                products[0]["quantity"] = max(0, quantity + delta)
            else:
                candidate[0]["status"] = "draft"
        else:
            candidate[0]["status"] = "draft"
    return candidate


def mutate_candidate_note(gold_orders: List[Dict[str, Any]], suffix: str) -> List[Dict[str, Any]]:
    candidate = copy.deepcopy(gold_orders)
    if candidate and isinstance(candidate[0], dict):
        order = candidate[0]
        note = order.get("note")
        order["note"] = "{}{}".format(note or "", suffix)
    return candidate


def mutate_candidate_product_attribute(gold_orders: List[Dict[str, Any]], suffix: str) -> List[Dict[str, Any]]:
    candidate = copy.deepcopy(gold_orders)
    if candidate and isinstance(candidate[0], dict):
        products = candidate[0].get("products") or []
        if products and isinstance(products[0], dict):
            attributes = products[0].get("attributes")
            products[0]["attributes"] = "{}{}".format(attributes or "", suffix)
        else:
            candidate[0]["status"] = "draft"
    return candidate


def mutate_candidate_order_id(gold_orders: List[Dict[str, Any]], suffix: str) -> List[Dict[str, Any]]:
    candidate = copy.deepcopy(gold_orders)
    if candidate and isinstance(candidate[0], dict):
        order = candidate[0]
        order["order_id"] = "{}{}".format(order.get("order_id") or "order", suffix)
    return candidate


def build_candidates(gold_answer: str, target_count: Optional[int] = None) -> List[str]:
    gold_orders = json.loads(gold_answer)
    mutation_payloads = [
        mutate_candidate_total_price(gold_orders, 1),
        mutate_candidate_drop_note(gold_orders),
        mutate_candidate_status(gold_orders, "draft"),
        mutate_candidate_store(gold_orders, 1),
        mutate_candidate_product_quantity(gold_orders, 1),
        mutate_candidate_total_price(gold_orders, 2),
        mutate_candidate_product_quantity(gold_orders, -1),
        mutate_candidate_note(gold_orders, " candidate"),
        mutate_candidate_product_attribute(gold_orders, " candidate"),
        mutate_candidate_order_id(gold_orders, "_alt1"),
    ]
    requested = target_count if target_count is not None and target_count >= 1 else len(mutation_payloads) + 1
    fallback_idx = 2
    while len(mutation_payloads) < requested + 4:
        mutation_payloads.extend(
            [
                mutate_candidate_total_price(gold_orders, fallback_idx),
                mutate_candidate_store(gold_orders, fallback_idx),
                mutate_candidate_product_quantity(gold_orders, fallback_idx),
                mutate_candidate_note(gold_orders, " candidate{}".format(fallback_idx)),
                mutate_candidate_order_id(gold_orders, "_alt{}".format(fallback_idx)),
            ]
        )
        fallback_idx += 1

    unique: List[str] = []
    for payload in mutation_payloads:
        item = canonical_json(payload)
        if item != gold_answer and item not in unique:
            unique.append(item)
    if target_count is not None and target_count >= 1:
        unique = unique[: max(0, target_count - 1)]
    unique.append(gold_answer)
    return unique


def load_manifest(path: Path) -> List[CaseSpec]:
    payload = load_json(path)
    if not isinstance(payload, list):
        raise EvalError(f"manifest must be a list: {path}")
    cases: List[CaseSpec] = []
    for item in payload:
        cases.append(
            CaseSpec(
                case_id=str(item["case_id"]),
                task_id=str(item["task_id"]),
                domain=str(item["domain"]),
                scenario=str(item["scenario"]),
                branch_count=int(item["branch_count"]),
                max_retries=int(item["max_retries"]),
            )
        )
    return cases


def resolve_task_path(data_root: Path, domain: str) -> Path:
    task_path = data_root / domain / "tasks.json"
    if not task_path.exists():
        raise EvalError(f"expected official VitaBench file not found: {task_path}")
    return task_path


def resolve_case(data_root: Path, case: CaseSpec, candidate_count: int) -> TaskRecord:
    task_path = resolve_task_path(data_root, case.domain)
    rows = load_json(task_path)
    if not isinstance(rows, list):
        raise EvalError(f"expected a list in {task_path}")
    selected: Optional[Dict[str, Any]] = None
    for row in rows:
        if str(row.get("id")) == case.task_id:
            selected = row
            break
    if selected is None:
        raise EvalError(f"task_id {case.task_id} not found in {task_path}")
    if not is_supported_record(selected, case.domain):
        raise EvalError(f"task_id {case.task_id} is not supported by the minimal Tree-DB bridge")
    gold_answer = build_gold_answer(selected)
    requested_branch_count = case.branch_count if candidate_count < 0 else max(1, candidate_count)
    candidates = build_candidates(gold_answer, requested_branch_count)
    branch_count = len(candidates)
    return TaskRecord(
        case=case,
        source_path=task_path,
        source_record=selected,
        question=extract_question(selected),
        context=compact_profile(selected),
        constraints=compact_constraints(selected),
        evidence=compact_evidence(selected),
        domain=case.domain,
        gold_answer=gold_answer,
        candidates=candidates,
        requested_branch_count=requested_branch_count,
        branch_count=branch_count,
    )


def context_key_base(task: TaskRecord, seed: int) -> str:
    return f"task:{task.case.task_id}:{task.case.case_id}:seed{seed}:shared"


def context_key_map(task: TaskRecord, seed: int) -> Dict[str, str]:
    base = context_key_base(task, seed)
    return {
        "question": f"{base}:question",
        "context": f"{base}:context",
        "constraints": f"{base}:constraints",
        "evidence": f"{base}:evidence",
        "domain": f"{base}:domain",
    }


def run_key_map(task: TaskRecord, mode: str, seed: int, run_id: str, run_tag: str = "") -> Dict[str, str]:
    keys = dict(context_key_map(task, seed))
    tag_part = f":tag{run_tag}" if run_tag else ""
    base = (
        f"task:{task.case.task_id}:{task.case.case_id}:{mode}:"
        f"req{task.requested_branch_count}:actual{task.branch_count}:seed{seed}{tag_part}:{run_id}"
    )
    keys["final_answer"] = f"{base}:final_answer"
    return keys


def connect_or_raise(host: str, port: int) -> SessionClient:
    cli = SessionClient(host, port)
    try:
        cli.connect()
    except OSError as exc:
        raise EvalError(f"failed to connect to Tree-DB at {host}:{port}: {exc}") from exc
    return cli


def expect_ok(resp: str, action: str) -> None:
    if not is_ok(resp):
        raise EvalError(f"{action} failed: {resp.strip()}")


def preload_context(host: str, port: int, keys: Dict[str, str], task: TaskRecord) -> float:
    cli = connect_or_raise(host, port)
    begin = time.perf_counter()
    try:
        expect_ok(cli.request(cmd_start()), "START preload")
        payload = {
            keys["question"]: task.question,
            keys["context"]: task.context,
            keys["constraints"]: task.constraints,
            keys["evidence"]: task.evidence,
            keys["domain"]: task.domain,
        }
        for key, value in payload.items():
            expect_ok(cli.request(cmd_put(key, value)), f"PUT preload {key}")
        expect_ok(cli.request(cmd_commit()), "COMMIT preload")
    finally:
        cli.close()
    return (time.perf_counter() - begin) * 1000.0


def fetch_value(cli: SessionClient, key: str) -> Tuple[str, float]:
    begin = time.perf_counter()
    expect_ok(cli.request(cmd_start()), "START fetch")
    resp = cli.request(cmd_get(key))
    if not resp.upper().startswith("OK VALUE "):
        if is_abort(resp):
            raise EvalError(f"GET {key} aborted: {resp.strip()}")
        raise EvalError(f"GET {key} failed: {resp.strip()}")
    expect_ok(cli.request(cmd_abort()), "ABORT fetch")
    return resp.strip()[9:], (time.perf_counter() - begin) * 1000.0


def inject_conflict(host: str, port: int, final_key: str, conflict_value: str) -> None:
    cli = connect_or_raise(host, port)
    try:
        expect_ok(cli.request(cmd_start()), "START conflict")
        expect_ok(cli.request(cmd_put(final_key, conflict_value)), "PUT conflict")
        expect_ok(cli.request(cmd_commit()), "COMMIT conflict")
    finally:
        cli.close()


def score_candidate(candidate: str, gold_answer: str) -> int:
    return int(candidate == gold_answer)


def choose_winner(candidates: Sequence[str], gold_answer: str) -> int:
    scored = [(score_candidate(candidate, gold_answer), index) for index, candidate in enumerate(candidates)]
    scored.sort(key=lambda item: (item[0], -item[1]), reverse=True)
    return scored[0][1]


def selected_candidates(task: TaskRecord) -> List[str]:
    return task.candidates[: task.branch_count]


def run_baseline(
    host: str,
    port: int,
    task: TaskRecord,
    keys: Dict[str, str],
    max_retries: int,
    run_id: str,
) -> RunStats:
    stats = RunStats(
        mode="baseline",
        case_id=task.case.case_id,
        task_id=task.case.task_id,
        scenario=task.case.scenario,
        run_id=run_id,
    )
    stats.expected_answer = task.gold_answer
    candidates = selected_candidates(task)
    begin = time.perf_counter()
    conflict_done = False
    cli = connect_or_raise(host, port)

    try:
        for attempt in range(max_retries + 1):
            stats.attempts += 1
            if attempt > 0:
                stats.retries += 1

            for _candidate in candidates:
                probe_begin = time.perf_counter()
                expect_ok(cli.request(cmd_start()), "START baseline probe")
                expect_ok(cli.request(cmd_get(keys["question"])), "GET probe question")
                expect_ok(cli.request(cmd_get(keys["context"])), "GET probe context")
                expect_ok(cli.request(cmd_get(keys["constraints"])), "GET probe constraints")
                expect_ok(cli.request(cmd_get(keys["evidence"])), "GET probe evidence")
                expect_ok(cli.request(cmd_abort()), "ABORT baseline probe")
                stats.probe_txns += 1
                stats.probe_latency_ms += (time.perf_counter() - probe_begin) * 1000.0

            winner_index = choose_winner(candidates, task.gold_answer)
            winner_candidate = candidates[winner_index]

            final_begin = time.perf_counter()
            expect_ok(cli.request(cmd_start()), "START baseline final")
            expect_ok(cli.request(cmd_get(keys["question"])), "GET final question")
            expect_ok(cli.request(cmd_get(keys["constraints"])), "GET final constraints")
            expect_ok(cli.request(cmd_put(keys["final_answer"], winner_candidate)), "PUT final_answer")

            if task.case.scenario == "absent_insert_conflict" and not conflict_done:
                inject_conflict(host, port, keys["final_answer"], "conflict_writer_value")
                stats.conflict_injected = True
                conflict_done = True
                expect_ok(cli.request(cmd_abort()), "ABORT baseline stale insert")
                stats.tx_aborts += 1
                stats.final_txn_latency_ms += (time.perf_counter() - final_begin) * 1000.0
                continue

            resp = cli.request(cmd_commit())
            stats.final_txn_latency_ms += (time.perf_counter() - final_begin) * 1000.0
            if is_ok(resp):
                stats.tx_commits += 1
                stats.success = True
                break
            if is_abort(resp):
                stats.tx_aborts += 1
                continue
            raise EvalError(f"baseline COMMIT failed: {resp.strip()}")

        stats.decision_latency_ms = stats.probe_latency_ms + stats.final_txn_latency_ms
        observed, fetch_ms = fetch_value(cli, keys["final_answer"])
        stats.fetch_latency_ms = fetch_ms
        stats.final_answer = observed
        stats.success = observed == task.gold_answer
        if not stats.success and not stats.error:
            stats.error = "final answer did not match the expected order JSON"
    except EvalError as exc:
        if not stats.error:
            stats.error = str(exc)
    finally:
        cli.close()
    stats.latency_ms = (time.perf_counter() - begin) * 1000.0
    return stats


def run_baseline_speculative(
    host: str,
    port: int,
    task: TaskRecord,
    keys: Dict[str, str],
    max_retries: int,
    run_id: str,
) -> RunStats:
    stats = RunStats(
        mode="baseline_speculative",
        case_id=task.case.case_id,
        task_id=task.case.task_id,
        scenario=task.case.scenario,
        run_id=run_id,
    )
    stats.expected_answer = task.gold_answer
    candidates = selected_candidates(task)
    begin = time.perf_counter()
    conflict_done = False
    cli = connect_or_raise(host, port)

    try:
        for attempt in range(max_retries + 1):
            stats.attempts += 1
            if attempt > 0:
                stats.retries += 1

            winner_index = choose_winner(candidates, task.gold_answer)
            winner_candidate = candidates[winner_index]

            winner_committed = False
            for index, candidate in enumerate(candidates):
                branch_begin = time.perf_counter()
                expect_ok(cli.request(cmd_start()), "START baseline speculative")
                expect_ok(cli.request(cmd_get(keys["question"])), "GET speculative question")
                expect_ok(cli.request(cmd_get(keys["context"])), "GET speculative context")
                expect_ok(cli.request(cmd_get(keys["constraints"])), "GET speculative constraints")
                expect_ok(cli.request(cmd_get(keys["evidence"])), "GET speculative evidence")
                expect_ok(cli.request(cmd_put(keys["final_answer"], candidate)), "PUT speculative final_answer")

                if (
                    task.case.scenario == "absent_insert_conflict"
                    and not conflict_done
                    and index == winner_index
                ):
                    inject_conflict(host, port, keys["final_answer"], "conflict_writer_value")
                    stats.conflict_injected = True
                    conflict_done = True
                    expect_ok(cli.request(cmd_abort()), "ABORT baseline speculative stale insert")
                    stats.tx_aborts += 1
                    stats.final_txn_latency_ms += (time.perf_counter() - branch_begin) * 1000.0
                    break

                if index == winner_index:
                    resp = cli.request(cmd_commit())
                    stats.final_txn_latency_ms += (time.perf_counter() - branch_begin) * 1000.0
                    if is_ok(resp):
                        stats.tx_commits += 1
                        winner_committed = True
                        stats.success = True
                        break
                    if is_abort(resp):
                        stats.tx_aborts += 1
                        break
                    raise EvalError(f"baseline_speculative COMMIT failed: {resp.strip()}")
                else:
                    expect_ok(cli.request(cmd_abort()), "ABORT baseline speculative loser")
                    stats.intentional_aborts += 1
                    stats.probe_txns += 1
                    stats.probe_latency_ms += (time.perf_counter() - branch_begin) * 1000.0

            if winner_committed:
                break

        stats.decision_latency_ms = stats.probe_latency_ms + stats.final_txn_latency_ms
        observed, fetch_ms = fetch_value(cli, keys["final_answer"])
        stats.fetch_latency_ms = fetch_ms
        stats.final_answer = observed
        stats.success = observed == task.gold_answer
        if not stats.success and not stats.error:
            stats.error = "final answer did not match the expected order JSON"
    except EvalError as exc:
        if not stats.error:
            stats.error = str(exc)
    finally:
        cli.close()
    stats.latency_ms = (time.perf_counter() - begin) * 1000.0
    return stats


def run_tree(
    host: str,
    port: int,
    task: TaskRecord,
    keys: Dict[str, str],
    max_retries: int,
    run_id: str,
) -> RunStats:
    stats = RunStats(mode="tree", case_id=task.case.case_id, task_id=task.case.task_id, scenario=task.case.scenario, run_id=run_id)
    stats.expected_answer = task.gold_answer
    candidates = selected_candidates(task)
    begin = time.perf_counter()
    conflict_done = False
    cli = connect_or_raise(host, port)

    try:
        for attempt in range(max_retries + 1):
            stats.attempts += 1
            if attempt > 0:
                stats.retries += 1

            expect_ok(cli.request(cmd_tstart()), "TSTART")

            phase_begin = time.perf_counter()
            expect_ok(cli.request(cmd_tget(0, keys["question"])), "TGET root question")
            expect_ok(cli.request(cmd_tget(0, keys["context"])), "TGET root context")
            expect_ok(cli.request(cmd_tget(0, keys["constraints"])), "TGET root constraints")
            expect_ok(cli.request(cmd_tget(0, keys["evidence"])), "TGET root evidence")
            stats.tree_root_read_ms += (time.perf_counter() - phase_begin) * 1000.0

            phase_begin = time.perf_counter()
            branch_ids: List[int] = []
            lazy_loser_writes = task.case.scenario != "absent_insert_conflict"
            for candidate in candidates:
                resp = cli.request(cmd_tbranch(0))
                expect_ok(resp, "TBRANCH")
                branch_id = parse_branch_id_from_resp(resp)
                if branch_id is None:
                    raise EvalError(f"failed to parse branch id from: {resp.strip()}")
                branch_ids.append(branch_id)
                if not lazy_loser_writes:
                    expect_ok(cli.request(cmd_tput(branch_id, keys["final_answer"], candidate)), f"TPUT branch {branch_id}")
            stats.tree_branch_ms += (time.perf_counter() - phase_begin) * 1000.0

            phase_begin = time.perf_counter()
            winner_index = choose_winner(candidates, task.gold_answer)
            winner_branch_id = branch_ids[winner_index]
            winner_candidate = candidates[winner_index]
            stats.winner_branch_id = winner_branch_id
            stats.tree_winner_select_ms += (time.perf_counter() - phase_begin) * 1000.0

            phase_begin = time.perf_counter()
            expect_ok(cli.request(cmd_twinner(winner_branch_id)), "TWINNER")
            expect_ok(cli.request(cmd_tgets(winner_branch_id, keys["question"])), "TGETS winner question")
            expect_ok(cli.request(cmd_tgets(winner_branch_id, keys["constraints"])), "TGETS winner constraints")
            expect_ok(cli.request(cmd_tput(winner_branch_id, keys["final_answer"], winner_candidate)), "TPUT winner final_answer")
            stats.tree_winner_refresh_ms += (time.perf_counter() - phase_begin) * 1000.0

            if task.case.scenario == "absent_insert_conflict" and not conflict_done:
                inject_conflict(host, port, keys["final_answer"], "conflict_writer_value")
                stats.conflict_injected = True
                conflict_done = True

            phase_begin = time.perf_counter()
            resp = cli.request(cmd_tcommit())
            stats.tree_commit_ms += (time.perf_counter() - phase_begin) * 1000.0
            if is_ok(resp):
                stats.tx_commits += 1
                stats.success = True
                break
            if is_abort(resp):
                stats.tx_aborts += 1
                continue
            raise EvalError(f"TCOMMIT failed: {resp.strip()}")

        stats.decision_latency_ms = (
            stats.tree_root_read_ms
            + stats.tree_branch_ms
            + stats.tree_winner_select_ms
            + stats.tree_winner_refresh_ms
            + stats.tree_commit_ms
        )
        observed, fetch_ms = fetch_value(cli, keys["final_answer"])
        stats.fetch_latency_ms = fetch_ms
        stats.final_answer = observed
        stats.success = observed == task.gold_answer
        if not stats.success and not stats.error:
            stats.error = "final answer did not match the expected order JSON"
    except EvalError as exc:
        if not stats.error:
            stats.error = str(exc)
    finally:
        cli.close()
    stats.latency_ms = (time.perf_counter() - begin) * 1000.0
    return stats


def print_case_intro(task: TaskRecord, preload_ms: float, repeats: int, workers: int) -> None:
    print(f"=== CASE {task.case.case_id} ===")
    print(f"task_id={task.case.task_id} domain={task.domain} scenario={task.case.scenario}")
    print(f"source={task.source_path}")
    print(f"question={safe_cli_text(task.question)}")
    print(
        f"requested_branch_count={task.requested_branch_count} branch_count={task.branch_count} "
        f"candidate_pool={len(task.candidates)} "
        f"repeats={repeats} workers={workers} warm_preload_ms={preload_ms:.2f}"
    )
    print()


def print_result(result: RunStats) -> None:
    print(
        f"[{result.mode}] run_id={result.run_id} success={result.success} attempts={result.attempts} "
        f"probe_txns={result.probe_txns} commits={result.tx_commits} aborts={result.tx_aborts} "
        f"intentional_aborts={result.intentional_aborts} retries={result.retries}"
    )
    print(
        f"[{result.mode}] total_ms={result.latency_ms:.2f} decision_ms={result.decision_latency_ms:.2f} "
        f"fetch_ms={result.fetch_latency_ms:.2f}"
    )
    if result.mode in ("baseline", "baseline_speculative"):
        print(
            f"[{result.mode}] probe_ms={result.probe_latency_ms:.2f} final_txn_ms={result.final_txn_latency_ms:.2f} "
            f"conflict_injected={result.conflict_injected}"
        )
    else:
        print(
            f"[{result.mode}] root_read_ms={result.tree_root_read_ms:.2f} branch_ms={result.tree_branch_ms:.2f} "
            f"winner_select_ms={result.tree_winner_select_ms:.2f} winner_refresh_ms={result.tree_winner_refresh_ms:.2f} "
            f"commit_ms={result.tree_commit_ms:.2f}"
        )
        print(f"[{result.mode}] winner_branch_id={result.winner_branch_id} conflict_injected={result.conflict_injected}")
    print(f"[{result.mode}] final_answer={safe_cli_text(result.final_answer)}")
    if result.error:
        print(f"[{result.mode}] error={safe_cli_text(result.error)}")
    print()


def run_result_row(result: RunStats) -> Dict[str, Any]:
    return {
        "mode": result.mode,
        "case_id": result.case_id,
        "task_id": result.task_id,
        "scenario": result.scenario,
        "run_id": result.run_id,
        "success": int(result.success),
        "attempts": result.attempts,
        "tx_commits": result.tx_commits,
        "tx_aborts": result.tx_aborts,
        "retries": result.retries,
        "probe_txns": result.probe_txns,
        "intentional_aborts": result.intentional_aborts,
        "winner_branch_id": result.winner_branch_id,
        "conflict_injected": int(result.conflict_injected),
        "latency_ms": round(result.latency_ms, 4),
        "decision_latency_ms": round(result.decision_latency_ms, 4),
        "fetch_latency_ms": round(result.fetch_latency_ms, 4),
        "probe_latency_ms": round(result.probe_latency_ms, 4),
        "final_txn_latency_ms": round(result.final_txn_latency_ms, 4),
        "tree_root_read_ms": round(result.tree_root_read_ms, 4),
        "tree_branch_ms": round(result.tree_branch_ms, 4),
        "tree_winner_select_ms": round(result.tree_winner_select_ms, 4),
        "tree_winner_refresh_ms": round(result.tree_winner_refresh_ms, 4),
        "tree_commit_ms": round(result.tree_commit_ms, 4),
        "error": result.error,
    }


def summarize_results(mode: str, task: TaskRecord, results: Sequence[RunStats], wall_ms: float) -> Dict[str, Any]:
    success_count = sum(1 for item in results if item.success)
    commits = sum(item.tx_commits for item in results)
    aborts = sum(item.tx_aborts for item in results)
    retries = sum(item.retries for item in results)
    decision_ms = sum(item.decision_latency_ms for item in results)
    total_ms = sum(item.latency_ms for item in results)
    fetch_ms = sum(item.fetch_latency_ms for item in results)
    probe_txns = sum(item.probe_txns for item in results)
    intentional_aborts = sum(item.intentional_aborts for item in results)
    attempts = sum(item.attempts for item in results)
    avg_total_ms = total_ms / len(results)
    avg_decision_ms = decision_ms / len(results)
    avg_fetch_ms = fetch_ms / len(results)
    end_to_end_tps = len(results) / (wall_ms / 1000.0) if wall_ms > 0 else 0.0
    decision_tps = len(results) / (decision_ms / 1000.0) if decision_ms > 0 else 0.0
    return {
        "mode": mode,
        "case_id": task.case.case_id,
        "task_id": task.case.task_id,
        "scenario": task.case.scenario,
        "requested_branch_count": task.requested_branch_count,
        "branch_count": task.branch_count,
        "runs": len(results),
        "success": success_count,
        "success_rate": success_count / float(len(results)) if results else 0.0,
        "attempts": attempts,
        "commits": commits,
        "aborts": aborts,
        "retries": retries,
        "probe_txns": probe_txns,
        "intentional_aborts": intentional_aborts,
        "wall_ms": wall_ms,
        "decision_ms": decision_ms,
        "total_ms": total_ms,
        "avg_total_ms": avg_total_ms,
        "avg_decision_ms": avg_decision_ms,
        "avg_fetch_ms": avg_fetch_ms,
        "end_to_end_tps": end_to_end_tps,
        "decision_tps": decision_tps,
    }


def summarize_batch(mode: str, task: TaskRecord, results: Sequence[RunStats], wall_ms: float) -> Dict[str, Any]:
    summary = summarize_results(mode, task, results, wall_ms)
    print(
        f"[summary:{mode}] case_id={task.case.case_id} scenario={task.case.scenario} runs={summary['runs']} "
        f"success={summary['success']} commits={summary['commits']} aborts={summary['aborts']} retries={summary['retries']}"
    )
    print(
        f"[summary:{mode}] wall_ms={summary['wall_ms']:.2f} avg_total_ms={summary['avg_total_ms']:.2f} "
        f"avg_decision_ms={summary['avg_decision_ms']:.2f} end_to_end_tps={summary['end_to_end_tps']:.2f} "
        f"decision_tps={summary['decision_tps']:.2f}"
    )
    print()
    return summary


def build_global_summary(batch_rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    grouped: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
    for row in batch_rows:
        grouped.setdefault((row["mode"], row["scenario"]), []).append(row)
    summary_rows: List[Dict[str, Any]] = []
    for (mode, scenario), rows in sorted(grouped.items()):
        total_runs = sum(row["runs"] for row in rows)
        total_success = sum(row["success"] for row in rows)
        total_wall_ms = sum(row["wall_ms"] for row in rows)
        total_decision_ms = sum(row["decision_ms"] for row in rows)
        total_commits = sum(row["commits"] for row in rows)
        total_aborts = sum(row["aborts"] for row in rows)
        total_retries = sum(row["retries"] for row in rows)
        end_to_end_tps = total_runs / (total_wall_ms / 1000.0) if total_wall_ms > 0 else 0.0
        decision_tps = total_runs / (total_decision_ms / 1000.0) if total_decision_ms > 0 else 0.0
        summary_rows.append(
            {
                "mode": mode,
                "scenario": scenario,
                "runs": total_runs,
                "success": total_success,
                "success_rate": total_success / float(total_runs) if total_runs else 0.0,
                "commits": total_commits,
                "aborts": total_aborts,
                "retries": total_retries,
                "wall_ms": total_wall_ms,
                "decision_ms": total_decision_ms,
                "end_to_end_tps": end_to_end_tps,
                "decision_tps": decision_tps,
            }
        )

    return summary_rows


def print_global_summary(batch_rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    if not batch_rows:
        return []
    print("=== GLOBAL SUMMARY ===")
    summary_rows = build_global_summary(batch_rows)
    for row in summary_rows:
        print(
            f"[global] mode={row['mode']} scenario={row['scenario']} runs={row['runs']} success={row['success']} "
            f"commits={row['commits']} aborts={row['aborts']} retries={row['retries']} "
            f"end_to_end_tps={row['end_to_end_tps']:.2f} decision_tps={row['decision_tps']:.2f}"
        )
    print()
    return summary_rows


def write_csv_rows(path: Path, rows: Sequence[Dict[str, Any]]) -> None:
    if not rows:
        return
    fieldnames: List[str] = []
    for row in rows:
        for key in row.keys():
            if key not in fieldnames:
                fieldnames.append(key)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def maybe_write_reports(
    summary_json: Optional[Path],
    summary_csv: Optional[Path],
    runs_csv: Optional[Path],
    config: Dict[str, Any],
    batch_rows: Sequence[Dict[str, Any]],
    global_rows: Sequence[Dict[str, Any]],
    run_rows: Sequence[Dict[str, Any]],
) -> None:
    if summary_json is not None:
        payload = {
            "config": config,
            "batch_summaries": list(batch_rows),
            "global_summaries": list(global_rows),
            "run_rows": list(run_rows),
        }
        with summary_json.open("w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2)
    if summary_csv is not None:
        write_csv_rows(summary_csv, batch_rows)
    if runs_csv is not None:
        write_csv_rows(runs_csv, run_rows)


def run_case_batch(
    mode: str,
    host: str,
    port: int,
    task: TaskRecord,
    seed: int,
    max_retries: int,
    repeats: int,
    workers: int,
    run_tag: str,
) -> Tuple[List[RunStats], float]:
    if mode == "baseline":
        runner = run_baseline
    elif mode == "baseline_speculative":
        runner = run_baseline_speculative
    else:
        runner = run_tree

    def execute_one(run_idx: int) -> RunStats:
        run_id = f"run{run_idx:04d}"
        keys = run_key_map(task, mode, seed, run_id, run_tag)
        return runner(host, port, task, keys, max_retries, run_id)

    begin = time.perf_counter()
    if workers <= 1:
        results = [execute_one(run_idx) for run_idx in range(repeats)]
    else:
        results_map: Dict[int, RunStats] = {}
        with ThreadPoolExecutor(max_workers=workers) as executor:
            future_map = {executor.submit(execute_one, run_idx): run_idx for run_idx in range(repeats)}
            for future in as_completed(future_map):
                results_map[future_map[future]] = future.result()
        results = [results_map[idx] for idx in range(repeats)]
    return results, (time.perf_counter() - begin) * 1000.0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run minimal real-data VitaBench evaluation against Tree-DB.")
    parser.add_argument("--data-root", required=True, help="Local official VitaBench dataset root")
    parser.add_argument("--manifest", default=str(DEFAULT_MANIFEST), help="Pinned case manifest")
    parser.add_argument("--host", default="127.0.0.1", help="Tree-DB host")
    parser.add_argument("--port", type=int, default=19091, help="Tree-DB port")
    parser.add_argument(
        "--mode",
        choices=["baseline", "baseline_speculative", "tree", "compare", "compare_all"],
        default="compare",
        help="Execution mode",
    )
    parser.add_argument("--seed", type=int, default=20260511, help="Deterministic run seed")
    parser.add_argument("--max-retries", type=int, default=-1, help="Override manifest retry budget")
    parser.add_argument("--repeats", type=int, default=1, help="Number of logical runs per case")
    parser.add_argument("--workers", type=int, default=1, help="Number of parallel workers per case")
    parser.add_argument("--candidate-count", type=int, default=-1, help="Override branch/candidate count deterministically")
    parser.add_argument("--run-tag", default="", help="Optional key namespace tag for isolating repeated experiments")
    parser.add_argument("--summary-json", default="", help="Optional path to write JSON summary output")
    parser.add_argument("--summary-csv", default="", help="Optional path to write per-batch CSV summary output")
    parser.add_argument("--runs-csv", default="", help="Optional path to write per-run CSV output")
    return parser


def main() -> None:
    args = build_parser().parse_args()
    random.seed(args.seed)
    data_root = Path(args.data_root).expanduser().resolve()
    manifest_path = Path(args.manifest).expanduser().resolve()
    if not data_root.exists():
        raise SystemExit(f"ERROR: VitaBench data root does not exist: {data_root}")
    if not manifest_path.exists():
        raise SystemExit(f"ERROR: manifest does not exist: {manifest_path}")
    if args.repeats <= 0:
        raise SystemExit("ERROR: --repeats must be >= 1")
    if args.workers <= 0:
        raise SystemExit("ERROR: --workers must be >= 1")

    cases = load_manifest(manifest_path)
    tasks = [resolve_case(data_root, case, args.candidate_count) for case in cases]
    batch_rows: List[Dict[str, Any]] = []
    run_rows: List[Dict[str, Any]] = []

    for task in tasks:
        preload_ms = preload_context(args.host, args.port, context_key_map(task, args.seed), task)
        print_case_intro(task, preload_ms, args.repeats, args.workers)
        if args.mode in ("baseline", "compare", "compare_all"):
            retries = task.case.max_retries if args.max_retries < 0 else args.max_retries
            results, wall_ms = run_case_batch(
                "baseline", args.host, args.port, task, args.seed, retries, args.repeats, args.workers, args.run_tag
            )
            run_rows.extend(run_result_row(item) for item in results)
            if args.repeats == 1:
                print_result(results[0])
            batch_rows.append(summarize_batch("baseline", task, results, wall_ms))
        if args.mode in ("baseline_speculative", "compare_all"):
            retries = task.case.max_retries if args.max_retries < 0 else args.max_retries
            results, wall_ms = run_case_batch(
                "baseline_speculative", args.host, args.port, task, args.seed, retries, args.repeats, args.workers, args.run_tag
            )
            run_rows.extend(run_result_row(item) for item in results)
            if args.repeats == 1:
                print_result(results[0])
            batch_rows.append(summarize_batch("baseline_speculative", task, results, wall_ms))
        if args.mode in ("tree", "compare", "compare_all"):
            retries = task.case.max_retries if args.max_retries < 0 else args.max_retries
            results, wall_ms = run_case_batch(
                "tree", args.host, args.port, task, args.seed, retries, args.repeats, args.workers, args.run_tag
            )
            run_rows.extend(run_result_row(item) for item in results)
            if args.repeats == 1:
                print_result(results[0])
            batch_rows.append(summarize_batch("tree", task, results, wall_ms))

    global_rows = print_global_summary(batch_rows)
    maybe_write_reports(
        summary_json=Path(args.summary_json).expanduser().resolve() if args.summary_json else None,
        summary_csv=Path(args.summary_csv).expanduser().resolve() if args.summary_csv else None,
        runs_csv=Path(args.runs_csv).expanduser().resolve() if args.runs_csv else None,
        config={
            "data_root": str(data_root),
            "manifest": str(manifest_path),
            "host": args.host,
            "port": args.port,
            "mode": args.mode,
            "seed": args.seed,
            "max_retries": args.max_retries,
            "repeats": args.repeats,
            "workers": args.workers,
            "candidate_count": args.candidate_count,
            "run_tag": args.run_tag,
        },
        batch_rows=batch_rows,
        global_rows=global_rows,
        run_rows=run_rows,
    )


if __name__ == "__main__":
    try:
        main()
    except (EvalError, socket.timeout, ConnectionError) as exc:
        raise SystemExit(f"ERROR: {exc}")
