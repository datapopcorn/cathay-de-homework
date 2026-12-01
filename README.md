# 國泰金控 Data Engineer 面試作業：Airflow Daily Transaction Pipeline

本專案使用 **Apache Airflow 2.10 + DuckDB + dbt** 設計並實作每日批次交易資料處理 ELT Pipeline，完整涵蓋檔案檢核、異常交易隔離（Quarantine）、跨檔去重與修正、前兩日回溯重算、Latest-State 冪等性、Backfill / Rerun 支援、Append-only 歷史稽核以及分級告警機制。

---

## 目錄

- [一、架構圖 &amp; 架構說明（服務選型依據）](#一架構圖--架構說明服務選型依據)
- [二、資料觀察及假設](#二資料觀察及假設)
- [三、資料檢核、建模及排程設計（依據資料的觀察及假設）](#三資料檢核建模及排程設計依據資料的觀察及假設)
- [四、重現與執行步驟（含 Output 說明）](#四重現與執行步驟含-output-說明)

---

## 一、架構圖 & 架構說明（服務選型依據）

### 1.1 系統架構圖

![系統架構圖](image/README/system-architecture.png)

### 1.2 資料血緣與資料模型

![資料血緣與資料模型](image/README/data-flow-lineage-full.png)

### 1.3 服務與技術選型依據

| 元件 / 決策                        | 選型方案                                                                         | 選型依據與取捨考量                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| ---------------------------------- | -------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **排程編排**                 | **Apache Airflow `2.10.5` (`LocalExecutor`)**                          | 符合題目 Airflow 2.x 與 Python 3.10+ 規範；相較 `CeleryExecutor` 不需額外維運 Redis/Worker，輕量好重現，同時支援完整 Backfill、Rerun、Timetable 與 `on_failure_callback`。所有 Airflow 服務共用單一 `airflow/Dockerfile`，確保 Webserver、Scheduler 與 Task 依賴 100% 一致。                                                                                                                                                                                                                                                                                                                                                                                                     |
| **Airflow Metadata DB**      | **獨立 `airflow-postgres`（PostgreSQL 16）**                             | 專責存放 Airflow 排程狀態、Task Instance 與 DAG Run 等高頻 OLTP Metadata（`LocalExecutor` 必備），與分析用的 DuckDB Warehouse 實體分離，各自獨立管理連線、資源與備份生命週期。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| **資料倉儲引擎**             | **DuckDB `1.1.3`**（`data/warehouse/warehouse.duckdb`）                | 單檔零維運的列式 OLAP 資料庫，具備向量化查詢與 Row Groups + Zone Maps 自動裁減，原生支援精確 `DECIMAL(18, 2)`、`TRY_STRPTIME` 與 `QUALIFY` 語法，極適合本機一鍵重現並與 dbt 無縫整合；針對單寫入鎖（single-writer lock）特性，搭配 Airflow `max_active_runs=1` 確保併發安全。                                                                                                                                                                                                                                                                                                                                                                                                  |
| **轉換建模與測試**           | **dbt (`dbt-core 1.9.2` + `dbt-duckdb 1.9.2`，以 `dbt build` 執行)** | 將所有列級轉型、異常分流、去重、回溯重算與資料契約測試宣告式集中於 SQL（Single Source of Truth），並可透過 **`dbt docs` 自動生成互動式資料字典與完整資料血緣（Data Lineage）**。**為什麼正式排程選 `dbt build` 而非 `dbt run` + `dbt test`**：`dbt build` 嚴格按血緣「建完一層立即測該層」（`source` → `stg` → `mart`），只要上游契約測試失敗即立刻熔斷 SKIP 下游，防止髒資料寫入下游 Mart；全部通過後才由 `export_and_archive` 對外發布 `output/*.csv`（對齊 WAP 精神）。**工程隔離**：裝在獨立 `/opt/dbt-venv` 並鎖定與 Airflow 相同的 `duckdb==1.1.3`，徹底避開與 Airflow 2.10 依賴衝突及儲存格式相容性問題。                           |
| **Warehouse DDL 獨立初始化** | **獨立 `warehouse/` 目錄 + `warehouse-init` 服務**                     | 遵循職責分離（Separation of Concerns）：Raw / Ops 建表 DDL 集中於 `warehouse/init/001_init_schema.sql`，於部署初始化階段執行，Airflow 排程 Task 僅執行純 DML，不將 DDL 混入業務程式碼。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| **未來上雲擴展性**           | **dbt `profiles.yml` 可攜式切換 & Partition 規劃**                       | 正式上雲時僅需將 `dbt/profiles.yml` 切換為 BigQuery / Snowflake  等雲端數倉，即可海量資料處理，SQL 模型與測試邏輯幾乎無須改寫。**實體分區與叢集規劃**（本機 DuckDB 無 `PARTITION BY` 語法，故以強型別 `DATE` 欄位預先對齊上雲設計）：① `fct_transactions` 採 `PARTITION BY transaction_date` + `CLUSTER BY (transaction_id, status, currency)`；② `mart_daily_summary` 採 `PARTITION BY transaction_date` + `CLUSTER BY (currency)` 並可搭配 BigQuery `insert_overwrite` 原子覆寫日期分區；③ `stg_transactions_history` 與 `mart_quarantine_transactions` 採 `PARTITION BY batch_date` 並設定 Partition Expiration（如 90～365 天）控管儲存成本。 |

### 1.4 環境需求、使用版本與專案結構

| 項目                           | 版本 / 需求                                        |
| ------------------------------ | -------------------------------------------------- |
| Docker / Docker Compose        | Docker 27.x / Compose v2                           |
| Python                         | `3.11.11`（容器內，符合 `>= 3.10`）            |
| Apache Airflow                 | `2.10.5`（`LocalExecutor`）                    |
| PostgreSQL（Airflow Metadata） | `16-alpine`                                      |
| DuckDB                         | `1.1.3`（Airflow 與 `/opt/dbt-venv` 同版鎖定） |
| dbt-core / dbt-duckdb          | `1.9.2` / `1.9.2`                              |

```text
.
├── ASSIGNMENT.md                        # 原始作業需求
├── README.md                            # 本說明文件
├── docker-compose.yml                   # airflow-postgres + airflow-init + warehouse-init + webserver + scheduler
├── pyproject.toml                       # Python 專案設定
├── .env.example                         # 環境變數範本（含選配 ALERT_WEBHOOK_URL、TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID）
├── sample_data/                         # 原始範例 CSV（保留不動，作為乾淨來源）
├── scripts/
│   ├── stage_sample_data.sh             # 複製 sample_data/*.csv 至 airflow/airflow_input/
│   ├── requeue_files.sh                 # Backfill / Rerun 前將指定日期檔搬回 airflow/airflow_input/
│   └── reset_env.sh                     # 一鍵清空容器、Volume、DuckDB、output 與所有 log（保留 sample_data/）
├── warehouse/                           # Warehouse DDL 與初始化專屬目錄
│   ├── init/001_init_schema.sql
│   └── init_warehouse.py
├── airflow/                             # Airflow 服務專屬目錄
│   ├── Dockerfile
│   ├── dags/daily_transaction_pipeline.py
│   ├── src/pipeline/                    # config / file_manager / validator / warehouse_client / alerting
│   ├── airflow_input/                   # 待處理 CSV 收件區（唯一讀取入口）
│   ├── airflow_success/                 # 執行成功歸檔區
│   └── airflow_fail/                    # 執行失敗歸檔區
├── dbt/                                 # dbt 建模與測試專屬目錄（無自訂 macro，落地 analytics schema）
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── models/
│   │   ├── staging/                     # sources.yml / schema.yml / stg_transactions.sql / stg_transactions_history.sql
│   │   └── marts/                       # schema.yml / fct_transactions.sql / mart_daily_summary.sql / mart_quarantine_transactions.sql
│   └── tests/                           # 筆數守恆 / 唯一粒度 / 總額對帳 singular tests
├── data/warehouse/                      # 執行後產出 warehouse.duckdb（gitignored，可一鍵重建）
└── output/                              # 實機執行後交付之 CSV 與告警輸出
```

---

## 二、資料觀察及假設

### 2.1 輸入範例資料逐檔盤點（`sample_data/`）

| 檔案名稱                      | 檔案大小 |                              欄位數 | 觀察到的資料異常與特殊情境                                                                                                                                                                                                                                                                                              |
| ----------------------------- | -------: | ----------------------------------: | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `transactions_20260601.csv` |    371 B |             5 欄（無 `currency`） | ① 初始 5 欄格式（無 `currency` 欄）；② `TXN0002` 同檔完全重複（2 列）；③ `TXN0003` 日期混用 `/`（`2026/06/01 11:30:00`）；④ `TXN0004` 缺 `customer_id`；⑤ `TXN0005` 負數金額 `-200`（`SUCCESS`）；⑥ `TXN0006` 狀態 `FAILED`；⑦ 交易時間落在 `06/01 09:10~14:40`（晚於 00:00 拋檔時間） |
| `transactions_20260602.csv` |    336 B |             5 欄（無 `currency`） | ① 沿用 5 欄舊格式（無 `currency` 欄）；② 金額改為浮點字串（`700.0`）；③ `TXN0008` 缺 `amount`；④ `TXN0009` 遲到資料（`2026-06-01 23:58:00`）；⑤ `TXN0010` 狀態 `PENDING`；⑥ `TXN0003` 跨檔重複（`800.0` vs `800`）；⑦ `TXN0011` 金額 `1100.0`（隔天將被修正）                          |
| `transactions_20260603.csv` |    360 B | **6 欄（新增 `currency`）** | ① **Schema Drift（Schema Evolution）**：上游由 5 欄擴充為 6 欄新增 `currency`，並出現外幣 `USD`（`TXN0016` = `25 USD`）；② `TXN0011` 跨檔修正金額與幣別（`1100.0/UNKNOWN` → `1200/TWD`）；③ `TXN0014` 非法日期（`2026-13-03 10:00:00`，第 13 月）；④ `TXN0015` 零元成功交易（`0`）     |
| `transactions_20260604.csv` |     67 B |                                6 欄 | 檔案大小 `>= 50 B`，但**僅有 Header、無任何資料列（0 rows）**                                                                                                                                                                                                                                                   |
| `transactions_20260605.csv` |      5 B |                   1 欄（`id\n1`） | **檔案大小 `< 50 B`** 且欄位結構崩壞（破壞性 Schema Drift）                                                                                                                                                                                                                                                     |

### 2.2 商業假設與對應處理原則

| 編號          | 發現的問題／特殊情境                                                                    | 處理假設                                                                                                                                                                  | 對應處理方式與原因                                                                                                                                                                                                                                                                     |
| ------------- | --------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **A1**  | **00:00 拋檔卻包含當日交易**                                                      | 正常情況 00:00 拋檔不應含當日交易，但實務上可能因**來源系統異常延遲拋檔**而混入當日交易                                                                             | 容許 `transaction_date <= batch_date`；但**非法日期**（如 `2026-13-03`）或**交易日期大於拋檔日期**（`transaction_date > batch_date`）一律判定為異常，送進異常交易表並觸發告警                                                                                        |
| **A2**  | **`06/03` 發生 Schema Drift（新增 `currency`）與多幣別（`TWD` / `USD`）** | 上游自 `06/03` 起由 5 欄演進為 6 欄並支援多幣別；歷史 5 欄舊檔（`06/01`~`06/02`）未明確標示幣別，在金融對帳上**不應臆測為 `TWD`**，且題目未提供每日匯率基準 | Pipeline 以現行 6 欄契約向下相容處理舊檔：缺 `currency` 一律補 **`UNKNOWN`** 並觸發 `WARNING` 告警；彙總表改以 **`(transaction_date, currency)`** 分組（符合「至少包含 `transaction_date`、`transaction_count`、`total_amount`」需求），避免不同幣別混加失真 |
| **A3**  | **負數成功交易（`TXN0005`: `-200`）**                                         | 金融交易中 `SUCCESS` 的負數金額代表合法的退款／沖正交易                                                                                                                 | 視為正常交易保留於合法明細並計入當日淨交易金額                                                                                                                                                                                                                                         |
| **A4**  | **零元成功交易（`TXN0015`: `0`）**                                            | 可能為點數全額折抵、零元優惠或零元授權交易                                                                                                                                | 視為正常交易保留，計入 `transaction_count` 與 `total_amount`                                                                                                                                                                                                                       |
| **A5**  | **缺少 `customer_id`（`TXN0004`）**                                           | 金融業 KYC 與稽核要求每筆交易必須可歸戶，缺客戶編號屬核心主檔缺失                                                                                                         | 視為異常交易，隔離至異常交易表（`MISSING_CUSTOMER_ID`）並觸發告警，不計入彙總                                                                                                                                                                                                        |
| **A6**  | **缺 `amount`（`TXN0008`）與非法日期（`TXN0014`）**                         | 金額或交易時間損毀，無法入帳與歸屬日期                                                                                                                                    | 送入異常交易表（`MISSING_OR_INVALID_AMOUNT` / `INVALID_TRANSACTION_TIME`）並觸發告警，不中斷同檔其他合法交易                                                                                                                                                                       |
| **A7**  | **日期格式混用（`/` vs `-`）與數值格式（`800` vs `800.0`）**              | 上游匯出格式不統一                                                                                                                                                        | 統一解析 ISO（`-`）與斜線（`/`）時間格式，金額一律轉型為 `DECIMAL(18, 2)` 精確十進位                                                                                                                                                                                             |
| **A8**  | **同檔重複（`TXN0002`）、跨檔重複（`TXN0003`）、跨檔修正（`TXN0011`）**     | 相同 `transaction_id` 若於後續批次重拋，以較新批次為最新真相                                                                                                            | 以 `transaction_id` 去重（`ORDER BY batch_date DESC, source_row_num DESC`），並搭配前 2 日回溯重算自動反映遲到資料（`TXN0009`）與金額/幣別修正（`TXN0011`：`1100.0/UNKNOWN` → `1200/TWD`）                                                                                |
| **A9**  | **非 `SUCCESS` 狀態（`TXN0006` `FAILED`、`TXN0010` `PENDING`）**        | 屬正常業務交易狀態，非資料品質異常                                                                                                                                        | 保留於合法明細表（`transactions.csv`），僅於「每日成功交易彙總」篩選 `status = 'SUCCESS'` 排除                                                                                                                                                                                     |
| **A10** | **空資料檔（`06/04`）與 `< 50B` 損毀檔（`06/05`）**                         | 上游產檔異常或檔案截斷                                                                                                                                                    | 判定該批次 `FAILED`、搬至 `airflow_fail/`、發送 `ERROR` 告警，不寫入數倉且不污染既有彙總                                                                                                                                                                                         |

### 2.3 範例資料預期對帳基準（`06/01` → `06/05`）

依上述假設推導，16 筆唯一 `transaction_id` 全數有跡可循（**11 筆 `SUCCESS` + 2 筆非 `SUCCESS` + 3 筆異常隔離 = 16，零漏資料**）：

| `transaction_date` | `currency` | `transaction_count` | `total_amount` | 組成明細                                                                                                                  |
| -------------------- | ------------ | --------------------: | ---------------: | ------------------------------------------------------------------------------------------------------------------------- |
| `2026-06-01`       | `UNKNOWN`  |                     5 |      `2750.00` | `TXN0001`(1200) + `TXN0002`(500, 去重) + `TXN0003`(800, 跨檔去重) + `TXN0005`(-200) + `TXN0009`(450, 0602 遲到) |
| `2026-06-02`       | `TWD`      |                     1 |      `1200.00` | `TXN0011`（0603 由 `1100.0/UNKNOWN` 更新為 `1200/TWD`）                                                             |
| `2026-06-02`       | `UNKNOWN`  |                     1 |       `700.00` | `TXN0007`(700)                                                                                                          |
| `2026-06-03`       | `TWD`      |                     3 |      `2600.00` | `TXN0012`(600) + `TXN0013`(2000) + `TXN0015`(0)                                                                     |
| `2026-06-03`       | `USD`      |                     1 |        `25.00` | `TXN0016`(25)                                                                                                           |

---

## 三、資料檢核、建模及排程設計（依據資料的觀察及假設）

本章說明如何將第二章的觀察與假設，完整落地為可測試、可追溯、可冪等重跑的工程實作。

### 3.1 嚴格單一入口檔案狀態機與檔案層檢核

- **檔案狀態機**（`airflow/src/pipeline/file_manager.py`）：
  - `airflow/airflow_input/`：待處理收件區（DAG **唯一讀取入口**，絕不跨目錄偷讀歸檔檔）。
  - `airflow/airflow_success/`：成功執行完畢後自動搬移至此歸檔。
  - `airflow/airflow_fail/`：檔案檢核失敗後立即搬移至此歸檔。
  - 若於指定日期執行時 `airflow_input/` 查無檔案，系統會判定 `FILE_NOT_FOUND` 失敗，並於告警訊息中診斷提示該檔是否已位於 `airflow_success/` 或 `airflow_fail/`，提醒透過 `./scripts/requeue_files.sh` 人工確認放回。
- **檔案層檢核關卡**（`airflow/src/pipeline/validator.py`，失敗採 `AirflowFailException` 快速失敗不浪費重試）：
  1. `FILE_NOT_FOUND`：目標檔案不存在
  2. `FILE_SIZE_TOO_SMALL`：`file_size < 50 bytes`（攔截 `0605` = 5 B）
  3. `EMPTY_FILE` / `EMPTY_DATA_ROWS`：無 Header 或 Header 以外 0 筆有效資料（攔截 `0604` = 67 B）
  4. `MISSING_REQUIRED_COLUMNS`：缺少核心 5 欄（`transaction_id`, `customer_id`, `transaction_time`, `amount`, `status`）
  5. **向下相容 Schema 差異偵測**：Pipeline 以現行 6 欄標準契約檢核，當遇到 `06/03` Schema Drift 之前的 5 欄舊檔（`06/01`、`06/02` 缺 `currency`）時標記 `schema_drift_detected=True`，於載入階段發送 `WARNING` 告警但不中斷處理。

### 3.2 ELT 分層建模與資料契約測試（`warehouse/` + `dbt/`）

```text
raw.transactions (Raw Transient Landing: 每次執行前清空，只留當次 batch，全 VARCHAR 無損)
       │
       ▼
analytics.stg_transactions (Staging View: 當次 batch 安全轉型、補 UNKNOWN、異常與同檔主鍵衝突分類)
       ├──► analytics.stg_transactions_history (Incremental Append-only: 永久保留每次排程歷史稽核)
       ├──► analytics.fct_transactions (Incremental delete+insert on transaction_id + Latest-State 防倒退)
       │           └──► analytics.mart_daily_summary (Incremental delete+insert on transaction_date 按日回溯重算)
       └──► analytics.mart_quarantine_transactions (Incremental 按 batch_date 覆寫累積異常明細)
```

1. **Raw 層（`raw.transactions`，Transient Landing）**：業務欄位與 CSV 1:1 維持原名且全以 `VARCHAR` 無損保留（系統欄位放最後），確保 `2026-13-03` 或空金額都能安全落地。每次執行於單一 Transaction 內先 `DELETE FROM raw.transactions` 清空再寫入當次批次，保持 Landing 層極輕量；歷史證據則由下游 `stg_transactions_history` 與 `airflow_success/` 歸檔 CSV 完整保存。
2. **Stage 層（`stg_transactions` 與 `stg_transactions_history`）**：

   - `stg_transactions`（View）：對當次批次使用 `COALESCE(TRY_STRPTIME(..., '%Y-%m-%d %H:%M:%S'), TRY_STRPTIME(..., '%Y/%m/%d %H:%M:%S'))` 與 `TRY_CAST(NULLIF(TRIM(amount), '') AS DECIMAL(18, 2))` 安全轉型，避免單筆髒值炸毀整批；缺 `currency` 補 `'UNKNOWN'`；依優先序標記 `error_code`（`MISSING_TRANSACTION_ID`、`MISSING_CUSTOMER_ID`、`INVALID_TRANSACTION_TIME`、`FUTURE_TRANSACTION_DATE`、`MISSING_OR_INVALID_AMOUNT`、`MISSING_STATUS`、`INTRA_FILE_PK_CONFLICT` 同檔主鍵內容衝突）與 `is_valid`。
   - `stg_transactions_history`（Incremental, **Append-only**）：每次成功進入 Stage 層時將當次完整 Stage 資料加上 `run_id` 與 `loaded_at` timestamp 永久附加保留，建立金融級 Audit Trail（即使同日重跑多次也不覆蓋歷史紀錄，且不影響下游冪等性）。
3. **Mart 層（全面 Incremental：`fct_transactions`、`mart_daily_summary`、`mart_quarantine_transactions`）**：

   - `fct_transactions`（Incremental `delete+insert`, `unique_key='transaction_id'`）：先對當次有效列去重，再與既有 `fct_transactions` 比對 **`WHERE existing.transaction_id IS NULL OR i.batch_date >= existing.batch_date`**——確保只有全新交易或更新／同日批次才覆寫，即使單獨重跑舊日（例如在 `06/03` 後重跑 `06/02`）也絕不覆蓋新批次的修正值；保留所有有效狀態（`SUCCESS` / `FAILED` / `PENDING`）作為 `output/transactions.csv` 與彙總的單一事實來源。
   - `mart_daily_summary`（Incremental `delete+insert`, `unique_key='transaction_date'`）：邏輯主鍵為 `(transaction_date, currency)`（由 `assert_summary_unique_grain.sql` 嚴格檢核），而 `delete+insert` 採 `unique_key='transaction_date'` 作為**整日分區覆寫鍵**——當某天內某幣別因修正而歸零（例如 `UNKNOWN` 轉為 `TWD`）時，整天舊列會先被刪除再重插，徹底防幽靈列；重算範圍為 `BETWEEN min(batch_date) - 2 DAYS AND max(batch_date) OR transaction_date IN (當次有效交易日)`。
   - `mart_quarantine_transactions`（Incremental，按當次 `batch_date` 先刪後插）：累積保留所有歷史異常列與 `raw_payload`，同日重跑亦保持冪等不重複，供維運排查與觸發 DQ 告警。
4. **分層熔斷資料契約與對帳測試（`dbt build` 內建執行，共 39 項測試）**：

   - 按血緣逐層在建模後立刻驗證，上游測試失敗時自動熔斷不執行下游 Mart；
   - `schema.yml` 驗證主鍵 `unique`、`not_null`、`accepted_values`；
   - `assert_row_conservation.sql`：數學驗證當次 `COUNT(raw.transactions) = COUNT(stg 合法列) + COUNT(當次 quarantine 列)`；
   - `assert_summary_unique_grain.sql`：驗證 `(transaction_date, currency)` 複合主鍵唯一；
   - `assert_summary_reconciles_with_detail.sql`：逐日逐幣別比對 `mart_daily_summary` 與 `fct_transactions WHERE status = 'SUCCESS'` 筆數及 `DECIMAL(18, 2)` 總額 100% 一致。

### 3.3 Airflow 排程、回溯重算與 Backfill / Rerun 冪等設計

- **排程與 `logical_date` 對齊**：採用 Airflow 2.x 內建 **`CronTriggerTimetable("30 0 * * *", timezone="Asia/Taipei")`**（`catchup=False`、`max_active_runs=1`）。與傳統 `CronDataIntervalTimetable` 不同，`2026-06-01 00:30+08:00` 觸發時其 `logical_date` 直接就是 `2026-06-01`，同時滿足「每日 00:30 讀取當日拋檔」與「Backfill 日期直接對應檔名不差一天」。
- **多模式彈性執行**：
  1. **排程／Backfill（1 DAG Run = 1 `batch_date`）**：每日各自獨立亮綠燈／紅燈，維運可觀測性最細。
  2. **無參數手動觸發（全掃描模式）**：未指定日期時自動掃描 `airflow/airflow_input/` 內所有 `transactions_YYYYMMDD.csv` 按日期排序一次批次消化；失敗檔立即歸檔至 `airflow_fail/` 並發 `ERROR` 告警，不阻斷合法檔完成處理與歸檔，全部匯出後若本輪有失敗檔則 DAG Run 仍判定為 `FAILED`。
  3. **手動帶參數（`--conf`）**：支援單日 `{"batch_date": "YYYY-MM-DD"}` 或區間 `{"start_date": "...", "end_date": "..."}`。
- **Latest-State 亂序 Rerun 冪等**：因為 `fct_transactions` 增量寫入時會與既有紀錄比對 `i.batch_date >= existing.batch_date`（僅允許新批次或同日覆寫），在 `06/03` 已修正 `TXN0011 = 1200/TWD` 後**單獨重跑 `06/02`**，只會增量重算 `06/01`~`06/02`，且 `TXN0011` 仍維持 `1200/TWD` 絕不倒退。

### 3.4 分級告警與維運追蹤機制

採用 **Pluggable AlertHandler**（`airflow/src/pipeline/alerting.py`，區分落地 **Sink** 與主動推播 **Notifier**），分兩級發送：

- **`ERROR`（阻斷型）**：檔案檢核失敗（`FILE_NOT_FOUND` / `FILE_SIZE_TOO_SMALL` / `EMPTY_DATA_ROWS` / `MISSING_REQUIRED_COLUMNS`）以及掛載於 DAG/Task 的 `on_failure_callback`（攔截 `dbt build` 建表或測試失敗與非預期例外，並透過 `[ALERT_EMITTED]` 防重複發送）。
- **`WARNING`（非阻斷 DQ 告警）**：與現行 6 欄契約不符之舊檔缺 `currency`、以及 `mart_quarantine_transactions` 偵測到異常交易列。

告警預設落地三個 **Sink**：`StructuredLogSink`（Task Log JSON）、`LocalFileSink`（`output/alerts/*.json`）、`DuckDBAlertSink`（`ops.pipeline_alerts`，容錯不遮蔽檔案告警），並選配兩個主動推播 **Notifier**：`WebhookNotifier`（設定 `ALERT_WEBHOOK_URL`）與 **`TelegramNotifier`**（設定 `TELEGRAM_BOT_TOKEN` + `TELEGRAM_CHAT_ID`）。每次執行亦記錄於 `ops.pipeline_runs`（含複合鍵 `(run_id, batch_date, try_number)`，完整保留重跑歷程）。

---

## 四、重現與執行步驟（含 Output 說明）

### 4.1 啟動方式

> **macOS 使用者提醒**：若專案位於受 macOS 隱私權保護的 `~/Documents` 下，請先至 **Docker Desktop → Settings → Resources → File Sharing** 確認該路徑已加入共享。

```bash
# 1. （選配）建立 .env，若需推送 Slack/Teams 或 Telegram 告警可填入 ALERT_WEBHOOK_URL 或 TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID
cp .env.example .env

# 2. 建置映像檔並啟動所有服務（自動完成 airflow-init 與 warehouse-init）
docker compose up -d --build

# 3. 確認服務狀態皆為 Up / Healthy
docker compose ps
```

- **Airflow Web UI**：`http://localhost:8080`（帳密：`airflow` / `airflow`）
- 預設 `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=true`，避免容器啟動瞬間誤觸發當日空檔排程。
- 若想將整個環境（容器、Postgres Volume、DuckDB、`output/`、歸檔 CSV 與所有 log）一鍵還原回完全空白狀態重測，可執行：
  ```bash
  ./scripts/reset_env.sh
  ```

### 4.2 Pipeline 執行方式（逐日演練 `06/01` → `06/05`）

#### Step 1：放檔至 `airflow/airflow_input/`

```bash
./scripts/stage_sample_data.sh --reset
```

（複製 `sample_data/transactions_*.csv` 至 `airflow/airflow_input/`，保留原始 `sample_data/` 不動。）

![1795967787221](image/README/1795967787221.png)

#### Step 2：逐日執行 `2026-06-01` ~ `2026-06-05` 並檢視每日 Output 變化

##### Day 1：`2026-06-01`（初始 5 欄舊檔、同檔去重、負數退款、缺 `customer_id` 隔離）

```bash
docker compose exec -T airflow-scheduler airflow dags backfill \
  --start-date 2026-06-01T00:00:00+08:00 \
  --end-date 2026-06-01T23:59:59+08:00 \
  daily_transaction_pipeline

# 檢視 Day 1 產出
cat output/daily_summary.csv
cat output/transactions.csv
cat output/quarantine_transactions.csv
```

- **預期觀察**：`2026-06-01 / UNKNOWN` = **4 筆 / `2300.00`**（`TXN0002` 同檔去重、`TXN0005` `-200` 保留、`TXN0006` `FAILED` 留於明細不入彙總、`TXN0004` 缺 `customer_id` 隔離）；檔案歸檔至 `airflow_success/`，並發出 Schema 缺 `currency` 與 Quarantine `WARNING` 告警。

> **Day 1 Output 截圖**

![1795970794672](image/README/1795970794672.png)

- daily_summary.csv

![1795970900079](image/README/1795970900079.png)

- transactions.csv

![1795970942313](image/README/1795970942313.png)

- quarantine_transactions.csv

![1795970975369](image/README/1795970975369.png)

- airflow_success/

![1795970983535](image/README/1795970983535.png)

- Telegram alert

![1795971043564](image/README/1795971043564.png)

##### Day 2：`2026-06-02`（遲到資料回溯重算 `06/01`、跨檔去重 `TXN0003`、缺金額隔離）

```bash
docker compose exec -T airflow-scheduler airflow dags backfill \
  --start-date 2026-06-02T00:00:00+08:00 \
  --end-date 2026-06-02T23:59:59+08:00 \
  daily_transaction_pipeline

# 檢視 Day 2 產出
cat output/daily_summary.csv
cat output/transactions.csv
cat output/quarantine_transactions.csv
```

- **預期觀察**：回溯重算 `2026-06-01` 納入遲到交易 `TXN0009 (+450)` 且 `TXN0003` 跨檔去重不重複計數 → `06-01 / UNKNOWN` 更新為 **5 筆 / `2750.00`**；新增 `06-02 / UNKNOWN` = **2 筆 / `1800.00`**（`TXN0007: 700` + `TXN0011: 1100`）；`TXN0008` 缺金額隔離、`TXN0010` `PENDING` 留明細不入彙總。

> **Day 2 Output 截圖**

![1795971093081](image/README/1795971093081.png)

- daily_summary.csv

![1795971270695](image/README/1795971270695.png)

- transactions.csv

![1795971305494](image/README/1795971305494.png)

- quarantine_transactions.csv

![1795971365745](image/README/1795971365745.png)

- airflow_success/

![1795971372687](image/README/1795971372687.png)

- Telegram alert

![1795971411381](image/README/1795971411381.png)

##### Day 3：`2026-06-03`（Schema Drift 新增 `currency`、`TXN0011` 跨檔修正回溯 `06/02`、外幣 `USD`、非法日期隔離）

```bash
docker compose exec -T airflow-scheduler airflow dags backfill \
  --start-date 2026-06-03T00:00:00+08:00 \
  --end-date 2026-06-03T23:59:59+08:00 \
  daily_transaction_pipeline

# 檢視 Day 3 產出
cat output/daily_summary.csv
cat output/transactions.csv
cat output/quarantine_transactions.csv
```

- **預期觀察**：回溯重算 `2026-06-02` 將 `TXN0011` 由 `1100/UNKNOWN` 修正為 `1200/TWD`（`06-02` 拆為 `TWD: 1 筆 / 1200.00` + `UNKNOWN: 1 筆 / 700.00`）；新增 `06-03 / TWD` = **3 筆 / `2600.00`**（含零元 `TXN0015`）與 `06-03 / USD` = **1 筆 / `25.00`**；`TXN0014` 非法日期 `2026-13-03` 隔離。

> **Day 3 Output 截圖**

![1795971511174](image/README/1795971511174.png)

- daily_summary.csv

![1795971543895](image/README/1795971543895.png)

- transactions.csv

![1795972003676](image/README/1795972003676.png)

- quarantine_transactions.csv

![1795972055215](image/README/1795972055215.png)

- airflow_success/

![1795972072043](image/README/1795972072043.png)

- Telegram alert

![1795972133064](image/README/1795972133064.png)

##### Day 4：`2026-06-04`（僅 Header 無資料列 → 失敗與 `ERROR` 告警）

```bash
docker compose exec -T airflow-scheduler airflow dags backfill \
  --start-date 2026-06-04T00:00:00+08:00 \
  --end-date 2026-06-04T23:59:59+08:00 \
  --continue-on-failures \
  daily_transaction_pipeline

# 檢視失敗歸檔、稽核紀錄與告警
ls -la airflow/airflow_fail output/alerts
cat output/pipeline_runs.csv
```

- **預期觀察**：67 B 但 0 筆資料列 → 判定 **`FAILED`（`EMPTY_DATA_ROWS`）**、搬移至 `airflow_fail/`、觸發 `ERROR` 告警，既有 `daily_summary.csv` 與 `transactions.csv` 不受影響。

> **Day 4 Output / Alert 截圖**

![1795972184430](image/README/1795972184430.png)

![1795972207100](image/README/1795972207100.png)

- daily_summary.csv

![1795972349048](image/README/1795972349048.png)

- transactions.csv

![1795972379153](image/README/1795972379153.png)

- quarantine_transactions.csv

![1795972401974](image/README/1795972401974.png)

- airflow_fail/

![1795972411069](image/README/1795972411069.png)

- Telegram alert

![1795972423576](image/README/1795972423576.png)

##### Day 5：`2026-06-05`（檔案小於 50 Bytes → 失敗與 `ERROR` 告警）

```bash
docker compose exec -T airflow-scheduler airflow dags backfill \
  --start-date 2026-06-05T00:00:00+08:00 \
  --end-date 2026-06-05T23:59:59+08:00 \
  --continue-on-failures \
  daily_transaction_pipeline

# 檢視失敗歸檔、稽核紀錄與告警
ls -la airflow/airflow_fail output/alerts
cat output/pipeline_runs.csv
```

- **預期觀察**：5 B `< 50 B` → 判定 **`FAILED`（`FILE_SIZE_TOO_SMALL`）**、搬移至 `airflow_fail/`、觸發 `ERROR` 告警，既有彙總不受影響。

> **Day 5 Output / Alert 截圖**

![1795972511504](image/README/1795972511504.png)

![1795972543398](image/README/1795972543398.png)

- daily_summary.csv

![1795972608705](image/README/1795972608705.png)

- transactions.csv

![1795972697637](image/README/1795972697637.png)

- quarantine_transactions.csv

![1795972667391](image/README/1795972667391.png)

- airflow_fail/

![1795972714551](image/README/1795972714551.png)

- Telegram alert

![1795972728698](image/README/1795972728698.png)

#### 其他手動觸發方式（全掃描／指定單日與區間）

```bash
# 手動無參數觸發（全掃描 airflow/airflow_input/ 內所有 CSV 單次批次消化）
docker compose exec -T airflow-scheduler airflow dags unpause daily_transaction_pipeline
docker compose exec -T airflow-scheduler airflow dags trigger daily_transaction_pipeline

# 手動指定單日或日期區間（--conf）
docker compose exec -T airflow-scheduler airflow dags trigger daily_transaction_pipeline \
  --conf '{"batch_date": "2026-06-03"}'
docker compose exec -T airflow-scheduler airflow dags trigger daily_transaction_pipeline \
  --conf '{"start_date": "2026-06-01", "end_date": "2026-06-03"}'
```

### 4.3 Backfill 與 Rerun 驗證

| 操作類型                       | 定義與情境                                                                    | 本專案驗證方式                                                                                                                                        |
| ------------------------------ | ----------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Backfill（歷史補跑）** | 針對過去**尚未執行過**的日期區間，一次建立多日獨立 DAG Run 依序補齊資料 | 重置環境後，以單一 `airflow dags backfill` 指令一次補跑 `06/01`～`06/05` 共 5 天                                                                |
| **Rerun（既有重跑）**    | 針對過去**已執行過**的特定日期重跑（例如修檔重補或驗證冪等）            | 先透過 `requeue_files.sh` 放檔，再以 `airflow dags trigger --conf '{"batch_date": "2026-06-02"}'` 單獨重跑 `06/02`，驗證不覆蓋 `06/03` 修正值 |

#### 4.3.1 Backfill 驗證（一次補跑 `2026-06-01` ~ `2026-06-05`）

```bash
# 1. 重置環境並重新啟動、放置 5 份範例檔
./scripts/reset_env.sh
docker compose up -d
./scripts/stage_sample_data.sh --reset

# 2. 一次下達區間 Backfill（自動展開為 5 個獨立 DAG Run，依 max_active_runs=1 逐日執行）
docker compose exec -T airflow-scheduler airflow dags backfill \
  --start-date 2026-06-01T00:00:00+08:00 \
  --end-date 2026-06-05T23:59:59+08:00 \
  --continue-on-failures \
  daily_transaction_pipeline

# 3. 檢查 Airflow 執行狀態與彙總對帳
docker compose exec -T airflow-scheduler airflow dags list-runs -d daily_transaction_pipeline
cat output/daily_summary.csv
cat output/pipeline_runs.csv
```

- **預期驗證重點**：
  1. Airflow Grid View 與 `list-runs` 顯示 **5 個獨立 Backfill Run**：`06/01`～`06/03` 為 `success`（3 綠燈）、`06/04`～`06/05` 為 `failed`（2 紅燈）；
  2. `daily_summary.csv` 最終結果與 4.2 逐日執行完全一致（5 列精確對帳）。

> **Backfill（`06/01` ~ `06/05`）驗證截圖**

![1795973316392](image/README/1795973316392.png)

![1795973501222](image/README/1795973501222.png)

![1795973522621](image/README/1795973522621.png)

#### 4.3.2 Rerun 驗證（單獨重跑 `2026-06-02`，驗證 Latest-State 不覆蓋 `06/03` 修正）

依據嚴格手動放檔 SOP，重跑前必須先將歸檔檔搬回 `airflow/airflow_input/`：

```bash
# 步驟 1：將 20260602 檔案從 airflow_success/ 搬回 airflow_input/
./scripts/requeue_files.sh 20260602
```

![1795973561819](image/README/1795973561819.png)

接著透過 `airflow dags trigger --conf` 指定單一 `batch_date` 重跑 `2026-06-02`（需確認 DAG 為 unpause 狀態讓 Scheduler 執行；也可於 Airflow Web UI 點 **Trigger DAG w/ config** 填入 `batch_date`）：

```bash
# 步驟 2：指定 batch_date 手動重跑 2026-06-02
docker compose exec -T airflow-scheduler airflow dags unpause daily_transaction_pipeline
docker compose exec -T airflow-scheduler airflow dags trigger daily_transaction_pipeline \
  --conf '{"batch_date": "2026-06-02"}'

# 步驟 3：驗證重跑結果不覆蓋 06/03 新批次修正值
cat output/daily_summary.csv
cat output/transactions.csv
cat output/pipeline_runs.csv
```

> （註：正式線上每日自動排程產生的 `scheduled` Run 亦可直接於 Airflow UI 點該 Run 按 **Clear** 重跑；而由 4.3.1 建立的 `BACKFILL_JOB` 則另有 `--reset-dagruns` 可覆寫重跑。）

- **預期驗證重點**：
  1. `daily_summary.csv`：`06-01` 與 `06-02` 的 `updated_at` 更新（僅重算回溯區間）、`06-03` 維持原時間戳不被波及，且 **`06-02 / TWD` 仍維持 `1 筆 / 1200.00`**（零倒退）；
  2. `transactions.csv`：`TXN0011` 仍維持 `amount=1200.00, currency=TWD, batch_date=2026-06-03`（未被 `06/02` 舊檔的 `1100.0 / UNKNOWN` 蓋回）；
  3. `pipeline_runs.csv`：保留原本 `backfill` 與本次 `manual_single_date` 兩次執行紀錄，且檔案再次歸檔至 `airflow_success/`。

> **Rerun（`2026-06-02`）驗證截圖**

![1795974706602](image/README/1795974706602.png)

- daily_summary.csv

![1795974828200](image/README/1795974828200.png)

- transactions.csv

![1795975001934](image/README/1795975001934.png)

- quarantine_transactions.csv

![1795974958203](image/README/1795974958203.png)

- Telegram alert

![1795975081783](image/README/1795975081783.png)

### 4.4 執行結果驗證方式

#### 1. 檢查檔案歸檔狀態與匯出 CSV

```bash
ls -la airflow/airflow_input airflow/airflow_success airflow/airflow_fail output/alerts
cat output/daily_summary.csv
cat output/transactions.csv
cat output/quarantine_transactions.csv
cat output/pipeline_runs.csv
```

預期歸檔結果：

- `airflow/airflow_input/`：空
- `airflow/airflow_success/`：`transactions_20260601.csv`、`transactions_20260602.csv`、`transactions_20260603.csv`
- `airflow/airflow_fail/`：`transactions_20260604.csv`、`transactions_20260605.csv`

#### 2. 獨立驗證 dbt 資料契約與對帳測試（39 項）

```bash
docker compose exec -T airflow-scheduler /opt/dbt-venv/bin/dbt test \
  --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt
```

驗證涵蓋：主鍵 `unique` / `not_null` / `accepted_values`、原始與合法+異常筆數守恆（`assert_row_conservation`）、`(transaction_date, currency)` 唯一性（`assert_summary_unique_grain`）及彙總與合法明細 `DECIMAL(18, 2)` 精確對帳（`assert_summary_reconciles_with_detail`）。

#### 3. 直接查詢 DuckDB 驗證數倉各層與歷史稽核表

```bash
docker compose exec -T airflow-scheduler python -c "
import duckdb
con = duckdb.connect('/opt/airflow/data/warehouse/warehouse.duckdb', read_only=True)
print('=== mart_daily_summary ===')
print(con.execute('SELECT transaction_date, currency, transaction_count, total_amount FROM analytics.mart_daily_summary ORDER BY 1, 2').fetchall())
print('=== stg_transactions_history (append-only audit) ===')
print(con.execute('SELECT batch_date, run_id, COUNT(*) AS rows FROM analytics.stg_transactions_history GROUP BY 1, 2 ORDER BY 1, 2').fetchall())
print('=== ops.pipeline_alerts ===')
print(con.execute('SELECT severity, event_type, batch_date FROM ops.pipeline_alerts ORDER BY timestamp_utc8').fetchall())
"
```

#### 4. 產生並檢視 dbt 資料字典與血緣圖（`dbt docs`）

```bash
# 在容器內產出資料字典與血緣靜態網頁（dbt/target/index.html）
docker compose exec -T airflow-scheduler /opt/dbt-venv/bin/dbt docs generate \
  --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt

# 於本機啟動靜態伺服器，瀏覽器開啟 http://localhost:8085 查看互動式血緣圖
python3 -m http.server 8085 -d dbt/target
```

![1795975337835](image/README/1795975337835.png)

### 4.5 Output 交付檔案說明

本專案 `output/` 目錄已保留實機執行 06/01~06/05 Backfill 與單日 Rerun `06/02` 後的真實產出：

| 輸出路徑                               | 來源 Model / 表                                      | 用途與內容說明                                                                                                                                                                                                                                                                               |
| -------------------------------------- | ---------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `output/daily_summary.csv`           | `analytics.mart_daily_summary`                     | **每日成功交易彙總**（欄位：`transaction_date`, `currency`, `transaction_count`, `total_amount`, `updated_at`）。實機重跑 `06/02` 後，可見 `06/01`~`06/02` 更新時間戳且 `TXN0011` 維持 `1200.00/TWD`，`06/03` 維持原時間戳不受波及。                             |
| `output/transactions.csv`            | `analytics.fct_transactions`                       | **有效去重交易事實表**（13 筆：11 筆 `SUCCESS` + 2 筆 `FAILED`/`PENDING`），提供與 `daily_summary.csv` 逐筆對帳依據。                                                                                                                                                          |
| `output/quarantine_transactions.csv` | `analytics.mart_quarantine_transactions`           | **異常交易隔離明細**（3 筆：`TXN0004`、`TXN0008`、`TXN0014`），附 `error_code`、`error_detail` 與原始 `raw_payload` 供追查與回饋上游。                                                                                                                                     |
| `output/pipeline_runs.csv`           | `ops.pipeline_runs`                                | **批次執行稽核報表**，記錄每次執行（含成功/失敗與 `try_number`）的檔名、大小、Schema Drift 狀態、原始/合法/隔離筆數、回溯日期、耗時與錯誤碼。                                                                                                                                        |
| `output/alerts/*.json`               | `AlertManager`（同步存於 `ops.pipeline_alerts`） | **結構化告警紀錄**，包含 `ERROR`（`06/04` 空資料列、`06/05` `<50B`）與 `WARNING`（`06/01`~`06/02` 舊檔缺 `currency`、`06/01`~`06/03` 異常隔離明細），內含 `dag_id`、`run_id`、`task_id`、`batch_date`、`file_path`、`file_size_bytes` 與 `log_url`。 |
