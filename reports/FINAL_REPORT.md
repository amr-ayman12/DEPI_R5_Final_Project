# التقرير النهائي — AI-Enhanced Customer Feedback Data Pipeline

تاريخ: 2026-11-26 · فولدر المشروع: `C:\Users\Marwan\Downloads\project_depi\feedback-pipeline`
(كل الشغل محلي. الـ GitHub متلمسش: الـ push متعطل في النسخة المحلية `origin (push) = DISABLED_NO_PUSH`، والـ commits محلية بس على branch اسمه `local-integration`.)

## الملخص في سطرين
الـ pipeline كله شغال end-to-end على الداتا الكاملة (71,497 سطر) من Airflow: 3 مصادر → Bronze → Spark → Silver → Hugging Face → Gold → Star Schema في PostgreSQL → Streamlit، و45 فحص جودة عدّوا كلهم. ملف Power BI متجهز (موديل + علاقات + DAX + صفحتين) بس **ما اتفتحش ولا اتحفظ كـ .pbix** لأن التحكم في الديسكتوب اترفض — محتاج منك دقيقتين (الخطوات تحت).

## جدول 1 — إتمام المشروع
| المكون | اللي كان موجود | اللي اتعمل | التقنية | الحالة | التحقق |
|---|---|---|---|---|---|
| Docker | compose ناقص (Airflow/Spark/PG) | compose كامل: postgres، spark-master/worker (+worker-2)، airflow، mock-api، dashboard، ollama، volumes، health checks | Docker Compose | ✅ | `start.ps1` كل الخدمات 200 |
| المصادر الـ 3 | CSV + mock API على الجهاز + loader | API بقى container (+health, /reviews/{id}, cursor, 503 simulation)، DB في قاعدة منفصلة `source_db` | CSV/FastAPI/PostgreSQL | ✅ | Bronze فيه csv/api/jdbc |
| Ingestion | ingest.py + watermark | قارئ CSV بـ PySpark، API بـ HTTP pagination، JDBC، schemas مشتركة، run log | PySpark | ✅ | 71,497 صف في 12 ث |
| Bronze/Silver/Gold | Parquet جزئي | lake على Docker volume (اتصلح مشكلة rename على Windows) | Parquet | ✅ | `inspect-lake.ps1` |
| Cleaning | clean.py + tests | dedupe بين الأيام كمان، subcategory للمنتجات | Spark | ✅ | 575 duplicate اتشالوا، 2 rejected |
| AI | enrich + retry | ربط بالـ config، guard للفشل الكامل، تصليح retry | HF RoBERTa + pandas_udf | ✅ | 70,920 prediction، 0 فشل |
| Data Quality | مفيش | `dq_checks.py` 4 مراحل، 45 فحص → `dq.check_results` | PySpark | ✅ | 45/45 passed |
| Star Schema | مفيش | dim_product/date/category/sentiment + fact + marts، load idempotent في transaction واحدة | PostgreSQL + Spark SQL | ✅ | fact = 70,920 = Gold ok |
| Airflow | مفيش DAG | DAG يومي بـ SparkSubmitOperator (11 task + LLM اختياري) | Airflow 2.10.4 | ✅ | 8 runs ناجحة |
| Streamlit | مفيش | داشبورد كامل بفلاتر | Streamlit + Plotly | ✅ | screenshots |
| Power BI | مفيش | PBIP: model.bim + DAX + report.json | Power BI | ⚠️ متجهز، مش متحقق جوه Desktop | — |
| LLM (اختياري) | مفيش | llm_extract.py (LangChain+Pydantic+Ollama) | qwen2.5:1.5b | ✅ اتشغل على 30 review | جودة متوسطة |
| Docs/Scripts | READMEs جزئية | README، diagrams، ERD، 10 scripts، 21 shortcut | — | ✅ | — |

## جدول 2 — البرامج
| البرنامج | النسخة | متسطب؟ | مطلوب؟ | بيشتغل فين | اللينك | الغرض |
|---|---|---|---|---|---|---|
| Docker Desktop | 29.9.3 (Compose v5.7) | ✅ موجود | مطلوب | Windows | https://www.docker.com/products/docker-desktop/ | تشغيل كل حاجة |
| WSL2 | default docker-desktop | ✅ | مطلوب | Windows | — | backend لـ Docker |
| Power BI Desktop | 2.145 (Jul 2025) | ✅ موجود | مطلوب (Serving) | Windows | https://www.microsoft.com/download/details.aspx?id=58494 | التقرير |
| DBeaver | موجود | ✅ | اختياري | Windows | https://dbeaver.io/download/ | تصفح PostgreSQL |
| VS Code / Git | موجود | ✅ | اختياري | Windows | — | الكود |
| Spark 3.5.3 + Java 17 + Python 3.10 | — | جوه Docker | مطلوب | Docker | — | المعالجة |
| Airflow 2.10.4 | — | جوه Docker | مطلوب | Docker | — | الـ orchestration |
| PostgreSQL 16.4 + JDBC 42.7.4 | — | جوه Docker | مطلوب | Docker | — | DB |
| PyTorch 2.5.1 CPU + Transformers 4.46.3 | — | جوه Docker | مطلوب | Docker | — | الموديل |
| FastAPI / Streamlit / pytest / LangChain / Ollama 0.5.7 | — | جوه Docker | مطلوب/اختياري | Docker | — | — |

**مش محتاج تسطب أي حاجة جديدة.** ما اتسطبش أي برنامج على Windows. الـ Java 25 / Python 3.13 / PySpark اللي على الجهاز مش مستخدمين (Spark 3.5 مش متوافق مع Java 25)، و`JAVA_HOME` (بيشاور على jdk-24 مش موجود) اتساب زي ما هو.

## جدول 3 — الواجهات
| الخدمة | اللينك | هتشوف إيه | متحقق؟ |
|---|---|---|---|
| Airflow | http://localhost:8080 (admin/admin) | DAG `feedback_etl` والـ runs والـ logs | ✅ 200 + screenshot |
| Spark Master | http://localhost:8081 | الـ worker والـ applications | ✅ |
| Spark Worker | http://localhost:8082 | الـ executors | ✅ |
| Mock API | http://localhost:8000/docs | Swagger + /reviews | ✅ |
| Streamlit | http://localhost:8501 | KPIs، رسوم، فلاتر، DQ | ✅ |
| PostgreSQL | localhost:5432 · user airflow / pass airflow · DB `feedback` و`source_db` | الجداول | ✅ port مفتوح من Windows |

## جدول 4 — نتائج الداتا (مقاسة فعلاً)
| | Sample (5k، 7 أيام) | Full (71,497، run واحد) |
|---|---|---|
| CSV | 2,000 | 28,597 |
| API | 1,500 | 21,449 |
| Database | 1,500 | 21,451 |
| إجمالي ingested = Bronze | 5,000 | 71,497 |
| Silver | 4,991 | 70,920 |
| Rejected | 0 | 2 (1 malformed_record، 1 empty_text) |
| Duplicates removed | 9 | 575 |
| Gold ناجح | 4,991 | 70,920 |
| Failed inference | 0 | 0 |
| Positive | 3,630 | 49,448 (69.7%) |
| Negative | 868 | 14,358 (20.2%) |
| Neutral | 493 | 7,114 (10.0%) |

الأداء (full): ingest 12.4 ث، clean 13.1 ث، enrich 1,472 ث (~48 review/ث على 4 cores CPU)، aggregate+load 20.4 ث، الـ DAG كله 26.8 دقيقة. الـ worker استهلك ~2.2 GB RAM. (الجهاز: i7-13620H، 16 GB، Docker عنده 8 GB.)
**الـ 100,000 صف:** مش ممكن بالداتا دي — الملف اللي الفريق اختاره فيه 71,497 سطر بس، واشتغلنا على كله.

## جدول 5 — الاختبارات
| الفئة | اتنفذ | نجح | فشل | ما اتنفذش | الحالة |
|---|---|---|---|---|---|
| Unit + Spark (ingest, payload, clean, enrich, mock API, DQ, aggregations, schemas, LLM sanitizer) | 48 | 47 | 0 | 1 (DAG test بيتعمل في Airflow) | ✅ |
| DAG + Live integration (API، source DB، Bronze/Silver/Gold، star schema، marts، DQ، dashboard) | 11 | 11 | 0 | 0 | ✅ |
| E2E عن طريق Airflow | 8 runs (7 أيام sample + full) | 8 | 0 | — | ✅ |
| Idempotency (rerun نفس اليوم) | 1 | 1 | 0 | — | ✅ أرقام متطابقة |
| فشل الموديل + retry (forced failure) | 1 | 1 | 0 | — | ✅ |
| Power BI داخل Desktop | 0 | — | — | 1 | ⚠️ |

الملفات: `reports/tests/`. ملحوظة: فيه run قديم فاشل في Airflow (`scheduled__2026-11-25`) من قبل تصليح الـ permissions — تاريخ مش مشكلة.

## جدول 6 — الفريق
| # | الدور | اتعمل | ملفات | يشرح إيه |
|---|---|---|---|---|
| 1 | Lead/Platform | Docker، DAG، common/ | docker-compose.yml، dags/، common/ | ليه Docker، الـ DAG، driver/executor |
| 2 | Ingestion | 3 readers + watermark | jobs/ingest.py، mock_api/ | 3 طرق مختلفة، الـ watermark |
| 3 | Text Processing | cleaning/dedupe/rejected | jobs/clean.py | الـ 8 قواعد، الـ reconciliation |
| 4 | AI | RoBERTa + retry | jobs/enrich.py، udf_test.py، retry_failed.py | pandas_udf، الاحتمالات، الـ dead-letter |
| 5 | DQ + DB | 45 check، star schema، aggregations | jobs/dq_checks.py، aggregate.py، sql/ | الـ grain، الـ upsert، الـ checks |
| 6 | Analytics/LLM/Docs | Power BI، Streamlit، LLM، docs | powerbi/، dashboard/، docs/ | العلاقات والـ measures، الداشبورد |
(تفاصيل: `docs/team_responsibilities.md`)

## جدول 7 — المتبقي
| المشكلة | السبب | التأثير | المطلوب |
|---|---|---|---|
| .pbix مش محفوظ | التحكم في Power BI Desktop اترفض | التقرير لسه PBIP | افتح `powerbi\CustomerFeedback.pbip` واعمل Refresh وSave As (الخطوات في `powerbi/README_PowerBI.md`). لو visual طلع error ضيفه من الـ Fields (الـ measures جاهزة) |
| 100k صف | الداتا 71,497 بس | أقل من هدف الخطة | إضافة category تاني لو الدكتور مصمم |
| LLM جودته متوسطة | موديل صغير 1.5B على CPU | `complaint` غالباً فاضي | موديل أكبر (مثلاً qwen2.5:7b) لو فيه RAM |
| Power BI refresh يدوي | Desktop مالوش scheduled refresh | لازم تضغط Refresh بعد كل run | — |

## بالمصري
- **المشروع بيعمل إيه؟** بياخد تعليقات العملاء من CSV وAPI وداتابيز، ينضفها بـ Spark، الموديل يقول كل تعليق positive ولا negative ولا neutral وبنسبة ثقة قد إيه، ويحط النتيجة في داتابيز جاهزة للتحليل والداشبورد.
- **إيه اللي كان موجود؟** الـ ingestion والـ mock API والتنضيف والـ enrichment والـ retry وشوية tests وcompose ناقص.
- **ضفت إيه؟** الـ DQ، الـ star schema، الـ aggregations، الـ DAG، Streamlit، ملف Power BI، الـ LLM، الـ scripts والـ shortcuts والتوثيق، وصلّحت مشاكل (rename على Windows، permissions، dedupe بين الأيام، category مكررة، pyarrow).
- **أشغله إزاي؟** افتح فولدر الديسكتوب **Customer Feedback Pipeline** → **Start Project** → **Run ETL Pipeline**. أو:
  `powershell -ExecutionPolicy Bypass -File scripts\start.ps1` ثم `scripts\run-pipeline.ps1 -Date 2026-11-07`.
- **أفتح إيه؟** Airflow 8080، Spark 8081، API 8000/docs، Dashboard 8501.
- **الداتا الأصلية؟** `data\raw\` و`sample\data\csv\` و`source_data\`، والنسخة الكاملة في `data\sources\full\`.
- **Bronze/Silver/Gold؟** شورتكت مش موجود — شغّل `scripts\inspect-lake.ps1` (أعداد وعينات) أو `scripts\export-lake.ps1` (ينسخ الـ Parquet لـ `data\lake_export\`).
- **الـ DAG؟** Airflow → `feedback_etl` → زرار ▶ Trigger، أو شورتكت Run ETL Pipeline.
- **نتايج الـ AI؟** Streamlit تبويب Review explorer، أو `SELECT * FROM dw.v_feedback`.
- **PostgreSQL؟** DBeaver → localhost:5432، user/pass `airflow`، DB `feedback` (schemas: dw، mart، dq).
- **الداشبورد؟** http://localhost:8501، وPower BI من شورتكت Open Power BI Report.
- **أنزّل إيه؟** ولا حاجة، كله موجود.
- **أقفله وأشغله تاني؟** Stop Project (الداتا بتفضل)، وبعدين Start Project.
- **أقدّمه للدكتور؟** اتبع `docs/demo_guide.md` (15 دقيقة، كل واحد يعرض جزءه).
- **الملفات النهائية:** الفولدر ده + الـ ZIP: `C:\Users\Marwan\Downloads\project_depi\feedback-pipeline_delivery.zip`، README، `docs\architecture.png`، `docs\database_erd.png`، والتقرير ده.
