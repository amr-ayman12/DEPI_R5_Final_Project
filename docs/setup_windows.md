# Windows setup

1. Install **Docker Desktop** (WSL2 backend): https://www.docker.com/products/docker-desktop/ — give it ≥ 8 GB RAM.
2. (Report) **Power BI Desktop**: https://www.microsoft.com/download/details.aspx?id=58494 (or Microsoft Store).
3. (Optional) **DBeaver Community**: https://dbeaver.io/download/ to browse PostgreSQL.
4. Open PowerShell in the project folder (or use the Desktop folder *Customer Feedback Pipeline*):

```powershell
powershell -ExecutionPolicy Bypass -File scripts\check-environment.ps1
powershell -ExecutionPolicy Bypass -File scripts\setup.ps1
powershell -ExecutionPolicy Bypass -File scripts\start.ps1
powershell -ExecutionPolicy Bypass -File scripts\run-pipeline.ps1 -Date 2026-11-07
```
`-ExecutionPolicy Bypass` applies only to that one command; no global policy change is needed.

Host Java/Python/PySpark are **not** used (the laptop has Java 25 and Python 3.13, which are not
compatible with Spark 3.5; the containers bring Java 17 + Python 3.10). `JAVA_HOME` on this laptop
points to a missing `jdk-24` folder; it does not affect the project and was left unchanged.
