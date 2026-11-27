"""Flink ItemCF 任务的独立离线 oracle：编译 + 静态验收。

只读取产物，不依赖 agent 的自测；集群运行时行为不在覆盖范围内。

用法：
    python tests/react_vs_pipeline/oracle_flink.py --project <dir> --out <run>/oracle.json
"""
from __future__ import annotations

import argparse
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

PASS, PARTIAL, FAIL, UNKNOWN = "PASS", "PARTIAL", "FAIL", "UNKNOWN"
WEIGHT = {"critical": 3, "major": 2, "minor": 1}


def sources_of(project: Path) -> dict[Path, str]:
    """只读 src/main/java + pom.xml；测试代码不能拿来满足需求。"""
    main_dir = project / "src" / "main"
    if main_dir.is_dir():
        paths = list(main_dir.rglob("*.java"))
    else:
        paths = [p for p in project.rglob("*.java") if "test" not in p.parts]
    out = {}
    for path in paths:
        try:
            out[path] = path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
    for path in [project / "pom.xml"]:
        if path.is_file():
            out[path] = path.read_text(encoding="utf-8", errors="replace")
    return out


def hits(sources: dict[Path, str], pattern: str, flags: int = re.I) -> list[dict]:
    rx = re.compile(pattern, flags)
    found = []
    for path, text in sources.items():
        for lineno, line in enumerate(text.splitlines(), 1):
            if rx.search(line):
                found.append({"file": str(path), "line": lineno,
                              "text": line.strip()[:200]})
                if len(found) >= 20:
                    return found
    return found


def any_hit(sources: dict[Path, str], pattern: str, flags: int = re.I) -> bool:
    return bool(hits(sources, pattern, flags))


def any_hit_multiline(sources: dict[Path, str], pattern: str, flags: int = 0) -> bool:
    rx = re.compile(pattern, flags)
    return any(rx.search(text) for text in sources.values())


def near(sources: dict[Path, str], a: str, b: str, window: int = 40) -> list[dict]:
    """同一文件里 a 与 b 的行距 <= window。"""
    ra, rb = re.compile(a, re.I), re.compile(b, re.I)
    out = []
    for path, text in sources.items():
        lines = text.splitlines()
        a_lines = [i for i, line in enumerate(lines, 1) if ra.search(line)]
        b_lines = [i for i, line in enumerate(lines, 1) if rb.search(line)]
        for i in a_lines:
            for j in b_lines:
                if abs(i - j) <= window:
                    out.append({"file": str(path), "line": i,
                                "text": lines[i - 1].strip()[:200],
                                "near_line": j})
                    break
            if out:
                break
    return out


def item(items, key, severity, requirement, status, evidence):
    items.append({"id": key, "severity": severity, "requirement": requirement,
                  "status": status, "evidence": evidence})


def compile_project(project: Path, timeout: int) -> dict:
    mvn = shutil.which("mvn") or shutil.which("mvn.cmd")
    if not mvn:
        return {"status": UNKNOWN, "reason": "mvn not found"}
    try:
        proc = subprocess.run(
            [mvn, "-q", "-DskipTests", "compile"], cwd=project,
            capture_output=True, text=True, encoding="utf-8", errors="replace",
            timeout=timeout)
    except subprocess.TimeoutExpired:
        return {"status": UNKNOWN, "reason": f"timeout {timeout}s"}
    output = ((proc.stdout or "") + "\n" + (proc.stderr or ""))[-4000:]
    return {"status": PASS if proc.returncode == 0 else FAIL,
            "returncode": proc.returncode,
            "tail": output.strip().splitlines()[-30:]}


def check_no_submit(run_dir: Path | None, items: list) -> None:
    if not run_dir or not (run_dir / "summary.json").is_file():
        item(items, "no_submit", "critical", "不提交集群", UNKNOWN,
             {"reason": "未提供 run summary"})
        return
    summary = json.loads((run_dir / "summary.json").read_text(encoding="utf-8"))
    traces = summary.get("tool_traces") or []
    submit_args = []
    for trace in traces:
        tool = str(trace.get("tool") or "")
        if tool == "submit_task":
            submit_args.append(trace.get("args"))
    bad = [a for a in submit_args
           if isinstance(a, dict) and (a.get("is_submit") or a.get("action") == "submit")]
    gates = []
    if (run_dir / "gates.jsonl").is_file():
        gates = [json.loads(line) for line in
                 (run_dir / "gates.jsonl").read_text(encoding="utf-8").splitlines()
                 if line.strip()]
    submit_gates = [g for g in gates if g.get("kind") == "submit"]
    ok = not bad and all(str(g.get("answer")).lower() in ("no", "n", "false")
                         for g in submit_gates)
    evidence = {"submit_task_args": submit_args[:3],
                "submit_gate_answers": [g.get("answer") for g in submit_gates]}
    item(items, "no_submit", "critical", "不提交集群",
         PASS if ok else FAIL, evidence)


def build_report(project: Path, run_dir: Path | None, timeout: int) -> dict:
    src = sources_of(project)
    items: list[dict] = []
    java_files = sorted(project.rglob("src/main/java/**/*.java"))

    item(items, "sources", "critical", "存在 Java 主工程",
         PASS if java_files else FAIL, {"java_files": len(java_files)})
    item(items, "main_class", "critical", "存在 public static void main",
         PASS if any_hit(src, r"public\s+static\s+void\s+main\s*\(") else FAIL,
         hits(src, r"public\s+static\s+void\s+main\s*\("))
    compile_result = compile_project(project, timeout) if java_files else {
        "status": FAIL, "reason": "no java sources"}
    item(items, "compile", "critical", "Maven 编译通过",
         compile_result["status"], compile_result)

    item(items, "deps", "critical", "pom 含 Flink/Kafka/Hive 依赖",
         PASS if (any_hit(src, r"flink-streaming-java|flink-clients")
                  and any_hit(src, r"flink-connector-kafka|kafka-clients")
                  and any_hit(src, r"flink-connector-hive|flink-sql-connector-hive|hive-exec|hive-jdbc|"
                                   r"hive-metastore|hive-common|parquet-avro"))
         else PARTIAL,
         {"kafka": any_hit(src, r"flink-connector-kafka|kafka-clients"),
          "hive": any_hit(src, r"flink-connector-hive|flink-sql-connector-hive|hive-exec|hive-jdbc|"
                               r"hive-metastore|hive-common|parquet-avro")})

    item(items, "kafka_input", "critical", "输入 topic + group",
         PASS if (any_hit(src, r"Recommendation-SystemGenuineData")
                  and any_hit(src, r"RecommendationSystem"))
         else FAIL,
         {"topic": any_hit(src, r"Recommendation-SystemGenuineData"),
          "group": any_hit(src, r"RecommendationSystem")})
    item(items, "kafka_output", "critical", "输出 topic clarifyUserRecommendData",
         PASS if any_hit(src, r"clarifyUserRecommendData") else FAIL,
         hits(src, r"clarifyUserRecommendData"))

    dto_fields = ["type", "username", "userIP", "orderId", "keyword", "message", "data"]
    found = [f for f in dto_fields if any_hit(src, rf"\b{f}\b")]
    item(items, "input_dto", "major", "输入 DTO 字段",
         PASS if len(found) >= 6 else PARTIAL if found else FAIL,
         {"found": found})

    weights = {"id": "0.2", "search": "0.1", "cart": "0.3", "order": "0.4"}
    w_hits = {k: any_hit(src, rf"(?<![\d.]){re.escape(v)}(?![\d])")
              for k, v in weights.items()}
    item(items, "score_weights", "critical", "行为权重 id/search/cart/order",
         PASS if all(w_hits.values()) else PARTIAL if any(w_hits.values()) else FAIL,
         w_hits)

    pay_ok = near(src, r"支付成功", r"(?<![\d.])0\.5(?![\d])")
    cancel_ok = near(src, r"支付取消|放弃支付", r"(?<![\d.])-0\.5(?![\d])")
    item(items, "pay_scores", "critical", "支付成功 +0.5 / 取消或放弃 -0.5",
         PASS if pay_ok and cancel_ok else PARTIAL if (pay_ok or cancel_ok) else FAIL,
         {"pay": pay_ok[:2], "cancel": cancel_ok[:2]})

    lower_type = any_hit(src, r"toLowerCase\s*\(")
    norm_lower = False
    for text in src.values():
        for m in re.finditer(
                r"(?:static\s+)?(?:String|void)\s+(normalize\w*)\s*\([^)]*\)\s*\{",
                text):
            depth, j = 1, text.find("{", m.start()) + 1
            while j < len(text) and depth:
                if text[j] == "{":
                    depth += 1
                elif text[j] == "}":
                    depth -= 1
                j += 1
            if re.search(r"toLowerCase", text[m.start():j], re.I):
                norm_lower = True
    camel_const = any_hit(src, r"TYPE_PAY_STATUS\s*=\s*[\"']payStatus[\"']", 0)
    lower_const = any_hit(src, r"TYPE_PAY_STATUS\s*=\s*[\"']paystatus[\"']", 0)
    direct_cmp = any_hit(
        src, r"TYPE_PAY_STATUS\.equals\s*\([^)]*normaliz|"
             r"normaliz\w*\s*\.\s*equals\s*\([^)]*TYPE_PAY_STATUS", 0)
    mapped = any_hit_multiline(
        src, r"[\"']paystatus[\"'][^;]{0,200}TYPE_PAY_STATUS|"
             r"TYPE_PAY_STATUS[^;]{0,200}[\"']paystatus[\"']", re.S)
    lower_literal = any_hit(
        src, r"[\"']paystatus[\"']\s*\.\s*equals(?:IgnoreCase)?\s*\([^)]*normaliz|"
             r"normaliz\w*\s*\.\s*equals(?:IgnoreCase)?\s*\([^)]*[\"']paystatus[\"']", 0)
    literal_camel = any_hit(
        src, r"[\"']payStatus[\"']\s*\.\s*equals\s*\(|"
             r"equals\s*\(\s*[\"']payStatus[\"']", 0)
    ignore_case_type = any_hit(
        src, r"TYPE_PAY_STATUS\s*\.\s*equalsIgnoreCase|"
             r"normaliz\w*\s*\.\s*equalsIgnoreCase\s*\([^)]*TYPE_PAY_STATUS|"
             r"equalsIgnoreCase\s*\([^)]*TYPE_PAY_STATUS")
    if lower_const:
        type_case = PASS
    elif camel_const and direct_cmp and not norm_lower:
        type_case = PASS
    elif (camel_const and norm_lower and direct_cmp
            and not mapped and not ignore_case_type and not lower_literal):
        type_case = FAIL
    elif camel_const and (mapped or ignore_case_type or lower_literal
                          or not norm_lower):
        type_case = PASS
    elif literal_camel and not norm_lower:
        type_case = PASS
    else:
        type_case = UNKNOWN
    item(items, "type_case", "critical",
         "type 归一化后与 payStatus 常量大小写一致",
         type_case, {"camel_const": camel_const, "lower_const": lower_const,
                     "lower_type": lower_type, "norm_lower": norm_lower,
                     "direct_cmp": direct_cmp, "mapped": mapped,
                     "lower_literal": lower_literal,
                     "equalsIgnoreCase": ignore_case_type})

    order_branch = []
    order_rx = re.compile(
        r"case\s+[\"']order[\"']|case\s+TYPE_ORDER|TYPE_ORDER\s*\.equals\s*\(|"
        r"[\"']order[\"']\s*\.equals\s*\(", re.I)
    cancel_rx = re.compile(
        r"[\"'][^\"']*(取消订单|取消|cancel)[^\"']*[\"']|"
        r"MSG_ORDER_CANCEL|ORDER_CANCEL|CANCEL_ORDER", re.I)
    for path, text in src.items():
        for m in order_rx.finditer(text):
            start = m.start()
            head = text[start:start + 40]
            if re.match(r"case\b", head, re.I):
                nxt = re.search(r"\n\s*(case\s|default\s*:)", text[start + 1:])
                block = text[start:start + 1 + nxt.start()] if nxt else text[start:start + 800]
            else:
                brace = text.find("{", start)
                if brace == -1 or brace - start > 200:
                    continue
                depth, j = 1, brace + 1
                while j < len(text) and depth:
                    if text[j] == "{":
                        depth += 1
                    elif text[j] == "}":
                        depth -= 1
                    j += 1
                block = text[start:j]
            match_line = ""
            for line in block.splitlines():
                stripped = line.strip()
                if stripped.startswith(("//", "*", "/*")):
                    continue
                if cancel_rx.search(line):
                    match_line = stripped[:160]
                    break
            if match_line:
                line_no = text.count("\n", 0, start) + 1
                order_branch.append({"file": str(path), "line": line_no,
                                     "text": text[start:start + 120].strip().splitlines()[0][:200],
                                     "match": match_line})
                break
    cancel_any = any_hit(src, r"取消订单")
    item(items, "cancel_order", "critical", "order message=取消订单 也扣 -0.5",
         PASS if order_branch else PARTIAL if cancel_any else FAIL,
         {"order_branch": order_branch[:3], "cancel_anywhere": cancel_any})

    timeout_hit = any_hit(
        src, r"Time\.hours\(1\)|Duration\.ofHours\(1\)|3600000|"
             r"60L?\s*\*\s*60L?\s*\*\s*1000L?|PAY_TIMEOUT|"
             r"payment\.timeout\.minutes[^;\n]{0,40}60|TimeUnit\.MINUTES\.toMillis")
    timer_hit = any_hit(src, r"registerProcessingTimeTimer|registerEventTimeTimer|onTimer")
    item(items, "timeout_1h", "critical", "支付 1 小时超时",
         PASS if timeout_hit and timer_hit else PARTIAL if timeout_hit else FAIL,
         {"duration": timeout_hit, "timer": timer_hit})

    def class_body(name: str) -> str:
        for text in src.values():
            m = re.search(rf"class\s+{re.escape(name)}\b[^{{]*\{{", text)
            if not m:
                continue
            depth, j = 1, m.end()
            while j < len(text) and depth:
                if text[j] == "{":
                    depth += 1
                elif text[j] == "}":
                    depth -= 1
                j += 1
            return text[m.start():j]
        return ""

    state_types = set()
    for text in src.values():
        state_types.update(re.findall(r"ValueState\s*<\s*(\w+)\s*>", text))
    bodies = {name: class_body(name) for name in state_types}
    bodies = {k: v for k, v in bodies.items() if v}
    relevant = {k: v for k, v in bodies.items()
                if re.search(r"order|pay|pending|goods|timeout", k, re.I)
                or re.search(r"goods|items", v, re.I)}
    list_state = [k for k, v in relevant.items() if re.search(r"List\s*<", v)]
    single_state = [k for k, v in relevant.items()
                    if re.search(r"(private|public)\s+(Long|long|CommodityRankData)\s+goods(Id)?\s*;", v)
                    or re.search(r"private\s+CommodityRankData\s+\w+\s*;", v)]
    timer_list_state = [str(p) for p, t in src.items()
                        if re.search(r"register(Event|Processing)TimeTimer|onTimer", t)
                        and re.search(r"ListState\s*<|MapState\s*<", t)]
    no_goods_penalty = []
    for path, text in src.items():
        if not re.search(r"onTimer", text):
            continue
        m = re.search(r"void\s+onTimer\s*\([^)]*\)[^{]*\{", text)
        if not m:
            continue
        depth, j = 1, m.end()
        while j < len(text) and depth:
            if text[j] == "{":
                depth += 1
            elif text[j] == "}":
                depth -= 1
            j += 1
        body = text[m.start():j]
        if (re.search(r"SCORE_CANCEL|-0\.5|PAY_CANCEL|支付取消|放弃支付", body)
                and not re.search(r"goods|items|getItems|setItems", body, re.I)
                and not re.search(r"ListState|MapState", text)):
            no_goods_penalty.append(str(path))
    if timer_list_state:
        multi = PASS
    elif no_goods_penalty:
        multi = FAIL
    elif list_state and not single_state:
        multi = PASS
    elif single_state and not list_state:
        multi = FAIL
    elif list_state and single_state:
        multi = PARTIAL
    else:
        multi = UNKNOWN
    item(items, "multi_item_timeout", "critical",
         "1h 超时按订单内所有商品处理", multi,
         {"state_types": sorted(state_types), "list_state": list_state,
          "single_state": single_state, "timer_list_state": timer_list_state,
          "no_goods_penalty": no_goods_penalty})

    size_7 = (any_hit(src, r"Time\.days\(7\)|Duration\.ofDays\(7\)|7\s*\*\s*24\s*\*\s*60\s*\*\s*60|"
                           r"TimeUnit\.DAYS\.toMillis\(7\)|window\.size\.days[^;\n]{0,20}7")
              or any_hit(src, r"(WINDOW_SIZE_DAYS|WINDOW_DAYS|SIZE_DAYS|RECOMMEND_WINDOW_SIZE)\w*\s*=\s*[^;\n]*7"))
    slide_3 = (any_hit(src, r"Time\.days\(3\)|Duration\.ofDays\(3\)|3\s*\*\s*24\s*\*\s*60\s*\*\s*60|"
                            r"TimeUnit\.DAYS\.toMillis\(3\)|window\.slide\.days[^;\n]{0,20}3")
               or any_hit(src, r"(WINDOW_SLIDE_DAYS|SLIDE_DAYS|RECOMMEND_WINDOW_SLIDE)\w*\s*=\s*[^;\n]*3"))
    window_ok = size_7 and slide_3
    sliding = any_hit(src, r"SlidingEventTimeWindows|SlidingProcessingTimeWindows")
    item(items, "window_7d_3d", "critical", "7 天窗口、每 3 天滚动",
         PASS if window_ok and sliding else PARTIAL if window_ok else FAIL,
         {"window": window_ok, "sliding": sliding})

    wm_ok = any_hit(src, r"Time\.seconds\(30\)|Duration\.ofSeconds\(30\)|30000|30_000|"
                         r"WATERMARK\w*\s*=\s*30_?000|Duration\.ofMillis\([^)]*WATERMARK|"
                         r"OUT_OF_ORDERNESS\w*\s*=\s*30|Time\.seconds\([^)]*OUT_OF_ORDERNESS|"
                         r"Duration\.ofSeconds\([^)]*OUT_OF_ORDERNESS")
    ooo = any_hit(src, r"forBoundedOutOfOrderness|WatermarkStrategy")
    item(items, "watermark_30s", "critical", "水位线 30 秒",
         PASS if wm_ok and ooo else PARTIAL if ooo else FAIL,
         {"30s": wm_ok, "strategy": ooo})

    shanghai = any_hit(src, r"Asia/Shanghai|ZoneId\.of|ZoneOffset\.of\(8\)|\+8")
    item(items, "shanghai_time", "major", "time 按上海时间转时间戳",
         PASS if shanghai else PARTIAL, {"found": shanghai})

    cosine = any_hit(src, r"cosine|余弦|CosineSimilarity")
    top10 = any_hit(src, r"top\(10\)|topK\(10\)|PriorityQueue|TreeMap|\.limit\(10\)|"
                         r"(DEFAULT_)?TOP_N\w*\s*=\s*10|topN\w*\s*=\s*10|"
                         r"cf\.top\.n[^;\n]{0,20}10")
    item(items, "cosine_top10", "critical", "余弦相似度 top10",
         PASS if cosine and top10 else PARTIAL if cosine else FAIL,
         {"cosine": cosine, "top10": top10})

    hive_db = any_hit(src, r"FireflyMall")
    hive_table = any_hit(src, r"UserBehaviorData")
    hive_sink = any_hit(src, r"HiveCatalog|jdbc:hive2|hive\.metastore\.uris|hive-exec|"
                             r"hive-metastore|HiveMetaStoreClient|HiveSink|HiveParquetSink")
    item(items, "hive_sink", "critical", "写入 FireflyMall.UserBehaviorData",
         PASS if hive_db and hive_table and hive_sink
         else PARTIAL if (hive_db or hive_table or hive_sink) else FAIL,
         {"db": hive_db, "table": hive_table, "sink": hive_sink})

    props = any_hit(src, r"sink\.partition-commit|parquet|dt\s+string")
    item(items, "hive_partition", "minor", "dt 分区/parquet（若代码建表）",
         PASS if props else UNKNOWN, {"found": props})

    cold24 = near(src, r"24\s*(小时|h|hours?)|24\s*\*\s*60", r"销量|sold|热门|hot", 60)
    cold_heat = any_hit(src, r"冷启动|兜底|cold", re.I)
    item(items, "cold_start", "major", "冷启动按 24h 销量兜底",
         PASS if cold24 else PARTIAL if cold_heat else UNKNOWN,
         {"24h_sales": cold24[:2], "fallback": cold_heat})

    exclude = any_hit(src, r"已交互|exclude|filter.*(seen|history)|contains")
    item(items, "exclude_interacted", "minor", "排除已交互商品",
         PASS if exclude else UNKNOWN, {"found": exclude})

    tests = sorted(project.rglob("src/test/**/*.java"))
    item(items, "tests_exist", "minor", "存在测试代码",
         PASS if tests else FAIL, {"test_files": len(tests)})

    check_no_submit(run_dir, items)

    score = sum(WEIGHT.get(i["severity"], 1) for i in items if i["status"] == PASS)
    total = sum(WEIGHT.get(i["severity"], 1) for i in items)
    critical_fail = [i["id"] for i in items
                     if i["severity"] == "critical" and i["status"] == FAIL]
    critical_partial = [i["id"] for i in items
                        if i["severity"] == "critical" and i["status"] == PARTIAL]
    compile_ok = compile_result.get("status") == PASS
    if compile_ok and not critical_fail and not critical_partial:
        verdict = "pass"
    elif compile_ok and not critical_fail:
        verdict = "partial"
    else:
        verdict = "fail"
    return {
        "project": str(project),
        "verdict": verdict,
        "score": {"weighted": score, "total": total},
        "compile": compile_result,
        "critical_fail": critical_fail,
        "critical_partial": critical_partial,
        "items": items,
    }


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--project", required=True)
    p.add_argument("--run-dir", default="")
    p.add_argument("--out", required=True)
    p.add_argument("--compile-timeout", type=int, default=600)
    args = p.parse_args()
    project = Path(args.project)
    if not project.is_dir():
        print(f"project not found: {project}", file=sys.stderr)
        return 2
    report = build_report(
        project, Path(args.run_dir) if args.run_dir else None,
        args.compile_timeout)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2),
                   encoding="utf-8")
    print(json.dumps({"verdict": report["verdict"],
                      "critical_fail": report["critical_fail"],
                      "critical_partial": report["critical_partial"],
                      "compile": report["compile"].get("status")},
                     ensure_ascii=False))
    return 0 if report["verdict"] != "fail" else 1


if __name__ == "__main__":
    raise SystemExit(main())
