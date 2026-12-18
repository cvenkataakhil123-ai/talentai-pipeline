# TalentAI — Event-Driven Talent Extraction Pipeline

**TalentAI** is a full-stack, event-driven talent extraction and candidate-matching web application built with **Python Flask**, **Boto3**, and responsive **HTML/CSS/JavaScript**. It ingests unstructured candidate resumes or profiles, extracts structured skills, experience, education, and certifications, scores candidates against active job requisitions, persists all data in **Amazon DynamoDB**, and dispatches real-time hiring events through **Amazon SNS**.

---

## 1. Architecture Overview

```mermaid
flowchart LR
    UI["Web UI (templates/*.html)"] -->|POST /api/pipeline/ingest| API["Flask Backend (app.py)"]
    API -->|Stage 1: CANDIDATE_INGESTED| SNS["Amazon SNS Topic"]
    API -->|Stage 2: NLP Skill Extraction| NLP["Talent Extractor & Job Scorer"]
    NLP -->|Stage 3: PutItem / UpdateItem| DDB[("Amazon DynamoDB (4 Tables)")]
    NLP -->|Stage 4: SKILLS_EXTRACTED / HIGH_MATCH_ALERT| SNS
    IAM["AWS IAM Role / Credentials"] -.->|Authorizes Boto3| API
    EC2["Amazon EC2 Host"] -->|Runs Gunicorn + IMDSv2| API
    EC2 -->|CloudWatch Agent: logs + metrics| CW["Amazon CloudWatch (Logs, Dashboard, Alarms)"]
    CW -->|Alarm notifications| SNS
    BUD["AWS Budgets / Cost Explorer"] -.->|Cost alerts by email| EC2
```

### Event-Driven Pipeline Stages
1. **Stage 1 — Ingestion Event (`CANDIDATE_INGESTED`)**: Accepts raw text or uploaded `.txt`/`.md`/`.json` resume files, logs an ingestion event, and publishes to Amazon SNS.
2. **Stage 2 — NLP Talent & Skill Extraction**: Extracts candidate name, email, phone, location, years of experience, seniority level, categorized skills (Cloud & AWS, Backend, Data & AI/ML, Frontend, Databases, Soft Skills), education, and certifications.
3. **Stage 3 — DynamoDB Persistence & Job Scoring**: Evaluates the extracted skills against all `OPEN` roles in `TalentAI_JobRequisitions`, calculates a weighted match score (`70%` required skills, `20%` preferred skills, `10%` experience), saves the candidate in `TalentAI_Candidates`, and updates supply metrics in `TalentAI_SkillAnalytics`.
4. **Stage 4 — Notification Dispatch (`SKILLS_EXTRACTED` / `HIGH_MATCH_ALERT`)**: Candidates scoring `>= 75%` are automatically marked `SHORTLISTED` and trigger a priority `HIGH_MATCH_ALERT` notification via Amazon SNS.

---

## 2. Project Folder Structure

```text
talentai-pipeline/
├── app.py                     # Complete Python Flask backend + Boto3 AWS integration
├── requirements.txt           # Python dependencies (Flask, Boto3, python-dotenv, Gunicorn)
├── .env.example               # Sample environment configuration
├── README.md                  # Full documentation & AWS setup guide
└── templates/                 # All HTML templates (CSS & JS embedded inside each file)
    ├── index.html             # Command Center Dashboard & Quick Ingest
    ├── pipeline.html          # Interactive Extraction Studio & SNS Payload Inspector
    ├── candidates.html        # Extracted Talent Directory & Shortlist Controls
    ├── jobs.html              # Job Requisitions & Role Matching Manager
    └── aws_architecture.html  # Live AWS / DynamoDB / SNS / IAM / EC2 Diagnostics
```

> **Note:** Per project architecture rules, there is **no `static/` folder** and **no additional Python backend files** outside `app.py`.

---

## 3. DynamoDB Database Design

TalentAI uses **4 dedicated Amazon DynamoDB tables**:

| Table Name | Partition Key (PK) | Key Type | Purpose |
|---|---|---|---|
| `TalentAI_Candidates` | `candidate_id` | String (`S`) | Stores candidate contact info, raw resume text, extracted skill categories, best matched job, match score, and pipeline status. |
| `TalentAI_JobRequisitions` | `job_id` | String (`S`) | Stores open job requisitions, minimum experience, required skills, and preferred skills. |
| `TalentAI_PipelineEvents` | `event_id` | String (`S`) | Stores immutable audit events (`CANDIDATE_INGESTED`, `SKILLS_EXTRACTED`, `HIGH_MATCH_ALERT`, `CANDIDATE_SHORTLISTED`) with SNS Message IDs and latency. |
| `TalentAI_SkillAnalytics` | `skill_name` | String (`S`) | Tracks candidate skill supply vs. job requisition demand counts across the pipeline. |

### How to Create the Tables Manually in AWS Console
Repeat the steps below for each of the 4 tables:
1. Sign in to the **AWS Management Console** and open **Amazon DynamoDB**.
2. Confirm your AWS Region in the top-right matches `AWS_REGION` in `.env` (default: `us-east-1`).
3. Click **Tables** in the left navigation, then click **Create table**.
4. Enter the **Table name** and **Partition key** (select **String**):
   - Table 1: Name = `TalentAI_Candidates`, Partition key = `candidate_id` (`String`)
   - Table 2: Name = `TalentAI_JobRequisitions`, Partition key = `job_id` (`String`)
   - Table 3: Name = `TalentAI_PipelineEvents`, Partition key = `event_id` (`String`)
   - Table 4: Name = `TalentAI_SkillAnalytics`, Partition key = `skill_name` (`String`)
5. Under **Table settings**, select **Customize settings** → **Capacity mode: On-demand** (recommended for beginners to avoid provisioned throughput costs).
6. Click **Create table** and wait until the status changes to **Active**.

*(Optional Shortcut: If your IAM user/role has `dynamodb:CreateTable` permission, you can also run `python app.py --init-aws` or click **Auto-Create DynamoDB Tables** on the `/aws` page.)*

---

## 4. Amazon SNS Setup (Event Notifications)

1. Open **Amazon SNS** in the AWS Console.
2. Go to **Topics** → **Create topic**.
3. Choose **Standard** type, enter Name `talentai-pipeline-events`, and click **Create topic**.
4. Copy the generated **ARN** (for example: `arn:aws:sns:us-east-1:123456789012:talentai-pipeline-events`) and paste it into `.env` as `SNS_TOPIC_ARN`.
5. *(Optional)* Click **Create subscription**, set **Protocol** to **Email**, enter your email address, and confirm the subscription link sent to your inbox. You can also subscribe directly from the `/aws` page inside the web app.

---

## 5. AWS IAM Configuration

Attach the following least-privilege IAM policy to either:
- An **IAM Role** attached to your **Amazon EC2** instance (recommended for production — no access keys stored on disk), OR
- An **IAM User** for local development (configure credentials with `aws configure` or `.env`).

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "TalentAIDynamoDBAccess",
      "Effect": "Allow",
      "Action": [
        "dynamodb:PutItem",
        "dynamodb:GetItem",
        "dynamodb:UpdateItem",
        "dynamodb:DeleteItem",
        "dynamodb:Scan",
        "dynamodb:DescribeTable",
        "dynamodb:CreateTable",
        "dynamodb:ListTables"
      ],
      "Resource": "arn:aws:dynamodb:*:*:table/TalentAI_*"
    },
    {
      "Sid": "TalentAISNSAccess",
      "Effect": "Allow",
      "Action": [
        "sns:Publish",
        "sns:Subscribe"
      ],
      "Resource": "arn:aws:sns:*:*:talentai-pipeline-events"
    }
  ]
}
```

---

## 6. Local Quickstart

```bash
# 1. Create and activate a virtual environment
python -m venv venv
# Windows PowerShell:
.\venv\Scripts\Activate.ps1
# Linux / macOS:
source venv/bin/activate

# 2. Install dependencies
pip install -r requirements.txt

# 3. Configure environment
cp .env.example .env

# 4. Run the Flask server
python app.py
```

Open **http://localhost:5000** in your browser.
- If AWS credentials and DynamoDB tables are active, TalentAI automatically runs in **AWS LIVE** mode.
- If AWS is not yet configured, `TALENTAI_MODE=auto` safely starts in **LOCAL DEMO MODE** backed by `talentai_local_store.json` with pre-seeded candidates, jobs, skills, and events so you can test every feature immediately.

---

## 7. Amazon EC2 Deployment Guide

1. **Launch EC2 Instance**:
   - AMI: **Ubuntu 24.04 LTS** or **Amazon Linux 2023** (`t3.micro` or `t3.small`).
   - Security Group Inbound Rules: Allow **SSH (22)** from your IP, and **Custom TCP (5000)** or **HTTP (80)** from `0.0.0.0/0`.
   - **IAM Instance Profile**: Attach the IAM Role containing the policy in Section 5.
2. **Install Python & Dependencies on EC2**:
   ```bash
   sudo apt update && sudo apt install -y python3-pip python3-venv git
   cd /home/ubuntu/talentai-pipeline
   python3 -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt
   ```
3. **Configure `.env` for Production**:
   ```env
   TALENTAI_MODE=aws
   FLASK_ENV=production
   PORT=5000
   AWS_REGION=us-east-1
   SNS_TOPIC_ARN=arn:aws:sns:us-east-1:123456789012:talentai-pipeline-events
   ```
4. **Run with Gunicorn**:
   ```bash
   gunicorn --workers 2 --bind 0.0.0.0:5000 app:app
   ```
5. **Health Check Endpoint**:
   Point your EC2 Target Group / ALB health check to `GET /health` (returns HTTP `200` with JSON status and active mode).

---

## 8. REST API Reference

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/health` | EC2 / Load Balancer health check |
| `GET` | `/api/dashboard` | KPIs, top skills, recent candidates & events |
| `POST` | `/api/pipeline/ingest` | Run 4-stage extraction pipeline (JSON or multipart file upload) |
| `GET` | `/api/candidates` | List/filter extracted candidates (`?q=&status=&min_score=`) |
| `PATCH` | `/api/candidates/<id>/status` | Update status (`SHORTLISTED`/`ARCHIVED`) & emit SNS event |
| `DELETE` | `/api/candidates/<id>` | Remove candidate record |
| `GET/POST` | `/api/jobs` | List or create job requisitions (auto re-scores candidates) |
| `DELETE` | `/api/jobs/<id>` | Delete a job requisition |
| `GET` | `/api/events` | Fetch pipeline event history |
| `GET` | `/api/skills` | Fetch skill demand & supply analytics |
| `GET` | `/api/aws/status` | Check Boto3, IAM Caller Identity, DynamoDB tables & EC2 IMDSv2 |
| `POST` | `/api/aws/bootstrap` | Auto-create the 4 DynamoDB tables via Boto3 |
| `POST` | `/api/aws/sns/subscribe` | Subscribe an email address to the SNS topic |
| `POST` | `/api/aws/sns/test` | Publish a test ping notification to Amazon SNS |

---

## 9. Monitoring, Logging & Cost Management

| Service | Purpose |
|---|---|
| Amazon CloudWatch Logs | Gunicorn and Nginx logs shipped from EC2 to `/talentai/*` log groups (7-day retention) |
| CloudWatch Metrics + Dashboard | CPU, memory and disk on `TalentAI-Dashboard` |
| CloudWatch Alarms | CPU > 80% and memory > 85%, notifying the SNS topic |
| AWS Budgets / Cost Explorer | Monthly budget with an 80% email alert |

**Log file locations on EC2**
- `/var/log/talentai/access.log` and `/var/log/talentai/error.log` (Gunicorn)
- `/var/log/nginx/access.log` and `/var/log/nginx/error.log` (Nginx)

Run Gunicorn with log files:
```bash
gunicorn --workers 2 --bind 0.0.0.0:5000 \
  --access-logfile /var/log/talentai/access.log \
  --error-logfile /var/log/talentai/error.log app:app
```
The EC2 IAM role needs the `CloudWatchAgentServerPolicy` managed policy. The CloudWatch Agent uses the instance's own region, so the agent config needs no region setting.
