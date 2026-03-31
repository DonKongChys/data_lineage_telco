# 05 - Enhance & Best Practices (VT)

## 1) Những cơ hội cải tiến nổi bật

- Tránh “drift parser”:
  - `vt/src/dag_log_v2.py` đang import parser từ `etl.common...` trong khi repo còn có `vt/src/analyze_spark_log.py`.
  - Best practice: xác định 1 source-of-truth cho parser logic để tránh cùng một job mà 2 nơi extract khác nhau.
- Chuẩn hoá metadata contract cho node/path:
  - rõ ràng định nghĩa node string nào là `path` sau trim, node nào là `dag_id: task_id`, và quy tắc match (đặc biệt khi có partition date).
- Chuẩn hoá quality coverage:
  - hiện warn buckets có sẵn, nhưng nên biến thành KPI (coverage % theo DAG/task, trend theo ngày).
- Nâng feature coverage cho column lineage:
  - VT v3 hiện chủ yếu là path-level.
  - Nếu business cần impact analysis theo cột, cân nhắc kế thừa ý tưởng “feature store + column read” từ VNPT.

## 2) Best practices khi dùng hiệu quả

- Luôn trace theo đúng `airflow_env`:
  - nếu DAG nằm ở dev, đảm bảo filter `/dev` không làm mất node bạn quan tâm.
- Khi mục tiêu là tìm nhanh quan hệ: ưu tiên `trace_type='input'/'output'` thay vì `all` để giảm nhiễu.
- Khi so sánh kết quả parser: dùng “golden application_id set” để snapshot expected paths.
- Document hoá quy ước `specific_node`:
  - node dạng `dag_id: task_id` thường dễ kiểm soát hơn node là path thô (vì path có thể bị `trim_date`).

## 3) Đề xuất roadmap enhance (không code)

- Giai đoạn 1: Contract + chất lượng
  - xác định entity model (dataset/job/run/task) ở mức giấy tờ
  - thiết kế KPI “lineage completeness” dựa trên warn buckets
- Giai đoạn 2: Parser unification
  - chọn 1 repo/module là canonical cho parse Spark log (đưa local/etl.common về một)
- Giai đoạn 3: Integration & observability
  - chuẩn hóa export sang lineage/catelog (OpenLineage-like) hoặc ít nhất là bảng summary phục vụ BI

