#!/usr/bin/env python3
"""把测试夹具准备成平台可识别的外部应用。

做四件事：
1. 复制到平台目录 tmp_code/spark/{date}/{app_name}；
2. 上传源码到 code.commit.path 下的 {app_type}/{date}/{app_name}；
3. 写 code.app_file_idx（app_type/app_name/source_dir/commit_cmd）；
4. 准备固定输入数据，生成 submit.sh。

不启动 Spark 作业；最后打印 scp/ssh 命令，由你复制到 node1 后执行。
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import shlex
import shutil
import sys
import uuid
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse

import psycopg
import yaml
from hdfs import InsecureClient

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
DEFAULT_CONFIG = ROOT / "config.yaml"
DEFAULT_FIXTURE = HERE / "fixtures" / "spark_skew"
RUNS = HERE / "runs"
APP_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]+$")
SKIP_DIRS = {"__pycache__", ".git", ".idea", ".venv", "venv", "runs"}
SKIP_SUFFIX = {".pyc", ".pyo", ".class", ".jar", ".log"}


def load_config(path: Path) -> dict:
    if not path.is_file():
        raise SystemExit(f"找不到配置：{path}")
    return yaml.safe_load(path.read_text(encoding="utf-8")) or {}


def hdfs_url(conf: dict) -> str:
    url = str((((conf.get("hadoop") or {}).get("hdfs") or {})
               .get("webhdfs") or {}).get("url") or "").strip()
    if not url:
        raise SystemExit("hadoop.hdfs.webhdfs.url 未配置")
    if "://" not in url:
        url = "http://" + url
    return url


def hdfs_user(conf: dict) -> str:
    return str((((conf.get("hadoop") or {}).get("hdfs") or {})
                .get("webhdfs") or {}).get("user") or "hadoop")


def hdfs_path(uri: str) -> str:
    return urlparse(uri).path if "://" in uri else uri


def postgres_conf(conf: dict) -> dict:
    pg = ((conf.get("databases") or {}).get("postgres") or {})
    if not pg:
        raise SystemExit("databases.postgres 未配置")
    return {
        "host": pg.get("host", "localhost"),
        "port": int(pg.get("port", 5432)),
        "user": pg.get("user", "postgres"),
        "password": pg.get("password", ""),
        "dbname": pg.get("db", "multiagentbigdataplatform"),
    }


def commit_root(conf: dict) -> str:
    code = ((conf.get("code") or {}).get("commit") or {})
    root = str(code.get("path") or "").strip()
    if not root:
        raise SystemExit("code.commit.path 未配置")
    return root.rstrip("/")


def spark_conf(conf: dict) -> dict:
    spark = (((conf.get("hadoop") or {}).get("yarn") or {}).get("spark") or {})
    return {
        "submit_bin": spark.get("submit_bin", "/export/server/spark3/bin/spark-submit"),
        "python": spark.get("python", ""),
        "archive": spark.get("archive", ""),
    }


def make_input(path: Path, hot: int, cold: int, cold_keys: int) -> dict:
    path.parent.mkdir(parents=True, exist_ok=True)
    counts = {"hot": int(hot)}
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(["key", "value"])
        for _ in range(hot):
            writer.writerow(["hot", 1])
        for i in range(cold_keys):
            key = "c%d" % i
            counts[key] = int(cold)
            for _ in range(cold):
                writer.writerow([key, 1])
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    counts["sha256"] = digest.hexdigest()
    return counts


def upload_tree(client: InsecureClient, local_dir: Path, remote_dir: str) -> int:
    count = 0
    for item in sorted(local_dir.rglob("*")):
        if not item.is_file():
            continue
        rel = item.relative_to(local_dir)
        if any(part in SKIP_DIRS or part.startswith(".") for part in rel.parts[:-1]):
            continue
        if item.name.startswith(".") or item.suffix.lower() in SKIP_SUFFIX:
            continue
        remote = remote_dir.rstrip("/") + "/" + rel.as_posix()
        parent = remote.rsplit("/", 1)[0]
        if parent and client.status(parent, strict=False) is None:
            client.makedirs(parent)
        client.upload(remote, str(item), overwrite=True)
        count += 1
    return count


def build_conf(spark: dict) -> list[str]:
    conf = [
        "--conf", "spark.yarn.submit.waitAppCompletion=false",
        "--conf", "spark.sql.shuffle.partitions=8",
        "--conf", "spark.sql.adaptive.enabled=false",
    ]
    if spark.get("archive"):
        conf += ["--conf", "spark.yarn.archive=%s" % spark["archive"]]
    py = str(spark.get("python") or "").strip()
    if py:
        conf += [
            "--conf", "spark.yarn.appMasterEnv.PYSPARK_PYTHON=%s" % py,
            "--conf", "spark.yarn.appMasterEnv.PYSPARK_DRIVER_PYTHON=%s" % py,
            "--conf", "spark.executorEnv.PYSPARK_PYTHON=%s" % py,
        ]
    return conf


def command_parts(app_name: str, main_file: str, input_uri: str,
                  output_uri: str, hold: int, spark: dict) -> list[str]:
    return [
        spark["submit_bin"],
        "--master", "yarn",
        "--deploy-mode", "cluster",
        "--name", app_name,
        "--driver-memory", "512m",
        "--executor-memory", "1g",
        "--executor-cores", "1",
        "--num-executors", "2",
        *build_conf(spark),
        main_file,
        "--input", input_uri,
        "--output", output_uri,
        "--hold-seconds", str(hold),
    ]


def write_submit_script(path: Path, app_name: str, input_uri: str,
                        output_uri: str, hold: int, spark: dict) -> None:
    py = str(spark.get("python") or "").strip()
    archive = str(spark.get("archive") or "").strip()
    lines = [
        "#!/usr/bin/env bash",
        "set -euo pipefail",
        'HERE="$(cd "$(dirname "$0")" && pwd)"',
        "APP_NAME=%s" % shlex.quote(app_name),
        "INPUT=%s" % shlex.quote(input_uri),
        "OUTPUT=%s" % shlex.quote(output_uri),
        "SPARK_SUBMIT=%s" % shlex.quote(spark["submit_bin"]),
        "PY=%s" % shlex.quote(py),
        "ARCHIVE=%s" % shlex.quote(archive),
        "CONF=(",
        "  --conf spark.yarn.submit.waitAppCompletion=false",
        "  --conf spark.sql.shuffle.partitions=8",
        "  --conf spark.sql.adaptive.enabled=false",
        ")",
        'if [ -n "$ARCHIVE" ]; then CONF+=(--conf "spark.yarn.archive=$ARCHIVE"); fi',
        'if [ -n "$PY" ]; then',
        '  CONF+=(--conf "spark.yarn.appMasterEnv.PYSPARK_PYTHON=$PY")',
        '  CONF+=(--conf "spark.yarn.appMasterEnv.PYSPARK_DRIVER_PYTHON=$PY")',
        '  CONF+=(--conf "spark.executorEnv.PYSPARK_PYTHON=$PY")',
        "fi",
        '"$SPARK_SUBMIT" --master yarn --deploy-mode cluster --name "$APP_NAME" \\',
        "  --driver-memory 512m --executor-memory 1g --executor-cores 1 --num-executors 2 \\",
        '  "${CONF[@]}" \\',
        '  "$HERE/src/main/python/spark_skew_job.py" \\',
        '  --input "$INPUT" --output "$OUTPUT" --hold-seconds %d' % hold,
        "",
    ]
    path.write_text("\n".join(lines), encoding="utf-8", newline="\n")
    path.chmod(0o755)


def ensure_admin_id(pg: dict, admin_id: int) -> int:
    with psycopg.connect(**pg) as conn:
        if admin_id:
            row = conn.execute(
                "select id from admin_info where id=%s and disabled=false",
                (int(admin_id),)).fetchone()
        else:
            row = conn.execute(
                "select id from admin_info where permission>=1 and disabled=false "
                "order by id limit 1").fetchone()
    if not row:
        raise SystemExit("找不到可用管理员；用 --admin-id 指定")
    return int(row[0])


def ensure_workspace(pg: dict, admin_id: int, app_name: str, date: str,
                     project_id: str) -> str:
    """确保 work.workspace 存在且 active；返回 workspace_id。"""
    with psycopg.connect(**pg) as conn:
        if project_id:
            row = conn.execute(
                "select workspace_id, status from work.workspace "
                "where workspace_id=%s", (project_id,)).fetchone()
            if not row:
                raise SystemExit("--project-id 指向的 workspace 不存在")
            if row[1] != "active":
                conn.execute(
                    "update work.workspace set status='active', archived_at=null, "
                    "updated_at=now() where workspace_id=%s", (project_id,))
                conn.commit()
            return str(row[0])
        row = conn.execute(
            "select workspace_id, status from work.workspace "
            "where admin_id=%s and app_type='spark' and project_date=%s "
            "and project_name=%s", (admin_id, date, app_name)).fetchone()
        if row:
            if row[1] != "active":
                conn.execute(
                    "update work.workspace set status='active', archived_at=null, "
                    "updated_at=now() where workspace_id=%s", (row[0],))
                conn.commit()
            return str(row[0])
        workspace_id = str(uuid.uuid4())
        conn.execute(
            "insert into work.workspace "
            "(workspace_id, admin_id, app_type, project_date, project_name, title, "
            " description, status, verify_status, summary, settings, "
            " created_at, updated_at) "
            "values (%s, %s, 'spark', %s, %s, %s, %s, 'active', 'unknown', '', "
            "        '{}'::jsonb, now(), now())",
            (workspace_id, admin_id, date, app_name,
             ("Spark 倾斜验收 %s" % app_name)[:128],
             "外部提交的 Spark 倾斜验收应用"),
        )
        conn.commit()
        return workspace_id


def upsert_db(pg: dict, app_name: str, source_dir: str,
              commit_cmd: str, project_id: str | None) -> None:
    sql = """
        insert into code.app_file_idx
            (app_type, app_name, source_type, source_dir, commit_cmd,
             project_id, idx_type, create_time, update_time)
        values ('SPARK', %s, 'hdfs', %s, %s, %s, 'brief', now(), now())
        on conflict (app_type, app_name) do update set
            source_type = excluded.source_type,
            source_dir = excluded.source_dir,
            commit_cmd = excluded.commit_cmd,
            project_id = coalesce(excluded.project_id, code.app_file_idx.project_id),
            idx_type = excluded.idx_type,
            update_time = now()
    """
    with psycopg.connect(**pg) as conn:
        conn.execute(sql, (app_name, source_dir, commit_cmd, project_id))
        conn.commit()


def select_db(pg: dict, app_name: str) -> dict | None:
    sql = """
        select app_type, app_name, source_type, source_dir, commit_cmd,
               project_id, idx_type, update_time
        from code.app_file_idx where app_type='SPARK' and app_name=%s
    """
    with psycopg.connect(**pg) as conn:
        row = conn.execute(sql, (app_name,)).fetchone()
    if not row:
        return None
    keys = ["app_type", "app_name", "source_type", "source_dir",
            "commit_cmd", "project_id", "idx_type", "update_time"]
    return dict(zip(keys, row))


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    ap = argparse.ArgumentParser(description="准备 Spark 倾斜验收外部应用")
    ap.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    ap.add_argument("--fixture", type=Path, default=DEFAULT_FIXTURE)
    ap.add_argument("--app-name", default="")
    ap.add_argument("--date", default="")
    ap.add_argument("--project-id", default="")
    ap.add_argument("--admin-id", type=int, default=0)
    ap.add_argument("--node1-dir", default="")
    ap.add_argument("--input", default="")
    ap.add_argument("--output", default="")
    ap.add_argument("--hold-seconds", type=int, default=300)
    ap.add_argument("--hot-records", type=int, default=800000)
    ap.add_argument("--cold-records", type=int, default=40000)
    ap.add_argument("--cold-keys", type=int, default=7)
    ap.add_argument("--force", action="store_true", help="覆盖本地项目目录")
    ap.add_argument("--clean-output", action="store_true", help="先删 HDFS 输出目录")
    ap.add_argument("--dry-run", action="store_true", help="只打印，不写文件/不连 HDFS/DB")
    args = ap.parse_args(argv)

    now = datetime.now()
    app_name = args.app_name or ("spark_skew_%s" % now.strftime("%Y%m%d_%H%M%S"))
    if not APP_NAME_RE.match(app_name):
        print("app_name 只能包含字母、数字、_ . -")
        return 1
    date = args.date or now.strftime("%Y-%m-%d")
    node1_dir = args.node1_dir or "/home/hadoop/acceptance/%s" % app_name
    input_uri = args.input or (
        "hdfs://node1:8020/app/acceptance/spark_skew/input/%s.csv" % app_name)
    output_uri = args.output or (
        "hdfs://node1:8020/app/acceptance/spark_skew/output/%s" % app_name)

    try:
        conf = load_config(args.config)
        root = commit_root(conf)
        spark = spark_conf(conf)
    except SystemExit as exc:
        print(exc)
        return 1

    source_dir = "%s/spark/%s/%s" % (root, date, app_name)
    local_project = ROOT / "tmp_code" / "spark" / date / app_name
    run_dir = RUNS / app_name
    input_local = run_dir / "input.csv"

    client = None
    if not args.dry_run:
        client = InsecureClient(hdfs_url(conf), user=hdfs_user(conf))
        archive = str(spark.get("archive") or "").strip()
        if archive:
            try:
                if client.status(hdfs_path(archive), strict=False) is None:
                    print("[warn] archive 不存在，提交时忽略：%s" % archive)
                    spark["archive"] = ""
            except Exception as exc:
                print("[warn] 检查 archive 失败，保留配置：%s: %s"
                      % (type(exc).__name__, exc))

    parts = command_parts(
        app_name, node1_dir + "/src/main/python/spark_skew_job.py",
        input_uri, output_uri, args.hold_seconds, spark)
    commit_cmd = " ".join(shlex.quote(p) for p in parts)

    print("[app]        %s" % app_name)
    print("[source]     %s" % source_dir)
    print("[project]    %s" % local_project)
    print("[input]      %s" % input_uri)
    print("[output]     %s" % output_uri)
    print("[node1 dir]  %s" % node1_dir)
    print("[commit]     %s" % commit_cmd)

    if args.dry_run:
        print("[dry-run] 不写文件、不连 HDFS/DB")
        return 0

    if local_project.exists():
        if not args.force:
            print("本地项目已存在；换个 app_name 或加 --force")
            return 1
        if "tmp_code" not in local_project.parts:
            print("拒绝删除不在 tmp_code 下的目录")
            return 1
        shutil.rmtree(local_project)
    local_project.parent.mkdir(parents=True, exist_ok=True)
    shutil.copytree(
        args.fixture, local_project,
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".git"),
    )
    run_dir.mkdir(parents=True, exist_ok=True)
    counts = make_input(input_local, args.hot_records, args.cold_records,
                        args.cold_keys)
    write_submit_script(local_project / "submit.sh", app_name,
                        input_uri, output_uri, args.hold_seconds, spark)

    input_path = hdfs_path(input_uri)
    source_path = hdfs_path(source_dir)
    output_path = hdfs_path(output_uri)
    input_parent = input_path.rsplit("/", 1)[0]
    if input_parent and client.status(input_parent, strict=False) is None:
        client.makedirs(input_parent)
    client.upload(input_path, str(input_local), overwrite=True)
    if args.clean_output:
        try:
            client.delete(output_path, recursive=True)
        except Exception:
            pass
    uploaded = upload_tree(client, local_project, source_path)
    if uploaded <= 0:
        print("源码上传数量为 0，检查夹具目录")
        return 1

    pg = postgres_conf(conf)
    try:
        admin_id = ensure_admin_id(pg, args.admin_id)
        workspace_id = ensure_workspace(
            pg, admin_id, app_name, date, args.project_id or "")
        upsert_db(pg, app_name, source_dir, commit_cmd, workspace_id)
    except SystemExit as exc:
        print(exc)
        return 1
    except Exception as exc:
        print("写 DB 失败：%s: %s" % (type(exc).__name__, exc))
        return 1
    row = select_db(pg, app_name)
    if not row:
        print("写 code.app_file_idx 后仍查不到，停止")
        return 1

    manifest = {
        "app_name": app_name,
        "date": date,
        "admin_id": admin_id,
        "workspace_id": workspace_id,
        "source_dir": source_dir,
        "local_project": str(local_project),
        "node1_dir": node1_dir,
        "input_uri": input_uri,
        "output_uri": output_uri,
        "expected_counts": counts,
        "commit_cmd": commit_cmd,
        "created_at": now.isoformat(timespec="seconds"),
    }
    (run_dir / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

    print("[ok] source files: %d" % uploaded)
    print("[ok] workspace: %s (admin=%s)" % (workspace_id, admin_id))
    print("[ok] code.app_file_idx: %s" % row)
    print("[ok] manifest: %s" % (run_dir / "manifest.json"))
    print()
    print("下一步（把项目复制到 node1 后提交）：")
    print('  scp -r "%s" hadoop@node1:/home/hadoop/acceptance/' % local_project)
    print('  ssh hadoop@node1 "cd %s && bash submit.sh"' % node1_dir)
    print("提交后在 Windows 侧等检查器写出 PENDING 错误，再启动运维 worker。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
