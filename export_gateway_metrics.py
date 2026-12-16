
#!/usr/bin/env python3
import argparse
import csv
import json
import os
import sys
from datetime import datetime, timezone
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from urllib.error import URLError, HTTPError


def parse_time(value):
    try:
        dt = datetime.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"时间格式错误：{value}"
        ) from exc

    if dt.tzinfo is None:
        raise argparse.ArgumentTypeError(
            "时间必须包含时区，例如 +08:00"
        )

    return dt


def export_metrics(args):
    start_ts = args.start.timestamp()
    end_ts = args.end.timestamp()

    if end_ts <= start_ts:
        raise ValueError("结束时间必须晚于开始时间")

    os.makedirs(args.out, exist_ok=True)

    params = urlencode({
        "query": args.query,
        "start": str(start_ts),
        "end": str(end_ts),
        "step": args.step,
    })

    url = (
        args.prometheus.rstrip("/")
        + "/api/v1/query_range?"
        + params
    )

    print("Prometheus:", args.prometheus)
    print("Query:", args.query)
    print("Start:", args.start.isoformat())
    print("End:", args.end.isoformat())
    print("Step:", args.step)
    print("正在查询，请稍候...")

    request = Request(
        url,
        headers={"User-Agent": "game-gateway-metrics-exporter"}
    )

    try:
        with urlopen(request, timeout=args.timeout) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        raise RuntimeError(
            f"Prometheus HTTP 错误：{exc.code} {exc.reason}"
        ) from exc
    except URLError as exc:
        raise RuntimeError(
            f"无法连接 Prometheus：{exc.reason}"
        ) from exc

    if payload.get("status") != "success":
        raise RuntimeError(
            "Prometheus 查询失败："
            + json.dumps(payload, ensure_ascii=False)
        )

    data = payload.get("data", {})
    if data.get("resultType") != "matrix":
        raise RuntimeError(
            f"返回类型不是 matrix：{data.get('resultType')}"
        )

    results = data.get("result", [])

    start_name = args.start.strftime("%Y%m%d_%H%M%S")
    end_name = args.end.strftime("%Y%m%d_%H%M%S")

    csv_path = os.path.join(
        args.out,
        f"gateway_metrics_{start_name}_{end_name}.csv"
    )

    info_path = os.path.join(
        args.out,
        f"gateway_metrics_{start_name}_{end_name}_info.txt"
    )

    series_count = 0
    sample_count = 0

    with open(csv_path, "w", newline="", encoding="utf-8-sig") as file:
        writer = csv.writer(file)

        writer.writerow([
            "timestamp_local",
            "timestamp_utc",
            "metric",
            "labels_json",
            "value",
        ])

        for series in results:
            labels = series.get("metric", {})
            metric_name = labels.get("__name__", "unknown")

            series_count += 1

            for timestamp, value in series.get("values", []):
                ts = float(timestamp)

                local_time = datetime.fromtimestamp(
                    ts
                ).astimezone().isoformat(timespec="seconds")

                utc_time = datetime.fromtimestamp(
                    ts,
                    tz=timezone.utc
                ).isoformat(timespec="seconds")

                writer.writerow([
                    local_time,
                    utc_time,
                    metric_name,
                    json.dumps(
                        labels,
                        ensure_ascii=False,
                        sort_keys=True
                    ),
                    value,
                ])

                sample_count += 1

    with open(info_path, "w", encoding="utf-8") as file:
        file.write("Game Gateway Prometheus Metrics Export\n")
        file.write(f"Prometheus: {args.prometheus}\n")
        file.write(f"Query: {args.query}\n")
        file.write(f"Start: {args.start.isoformat()}\n")
        file.write(f"End: {args.end.isoformat()}\n")
        file.write(f"Step: {args.step}\n")
        file.write(f"Series count: {series_count}\n")
        file.write(f"Sample count: {sample_count}\n")
        file.write(f"CSV: {csv_path}\n")

    print()
    print("导出完成！")
    print("时间序列数量:", series_count)
    print("数据点数量:", sample_count)
    print("CSV 文件:", csv_path)
    print("说明文件:", info_path)


def main():
    parser = argparse.ArgumentParser(
        description="Export Game Gateway Prometheus metrics to CSV"
    )

    parser.add_argument(
        "--prometheus",
        default="http://127.0.0.1:9091"
    )

    parser.add_argument(
        "--query",
        default='{job="game_gateway"}'
    )

    parser.add_argument(
        "--start",
        required=True,
        type=parse_time
    )

    parser.add_argument(
        "--end",
        required=True,
        type=parse_time
    )

    parser.add_argument(
        "--step",
        default="15s"
    )

    parser.add_argument(
        "--out",
        default="/mnt/e/game_gateway_monitoring"
    )

    parser.add_argument(
        "--timeout",
        type=int,
        default=120
    )

    args = parser.parse_args()

    try:
        export_metrics(args)
    except Exception as exc:
        print("导出失败：", exc, file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()

