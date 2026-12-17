"""
TalentAI - Event-Driven Talent Extraction Pipeline
==================================================
Backend Server (Flask + Boto3 AWS Integration)

Supported AWS Services:
  1. Amazon DynamoDB  -> Stores candidates, job requisitions, pipeline events, and skill analytics
  2. Amazon SNS       -> Publishes event-driven pipeline notifications (ingested, extracted, high-match, shortlisted)
  3. AWS IAM / STS    -> Verifies active IAM User or EC2 Instance Profile identity without hardcoding secrets
  4. Amazon EC2       -> Deployment-ready Flask app with /health check and IMDSv2 metadata detection

Folder Structure Rule:
  - All HTML/CSS/JS templates live inside `templates/`
  - All Python backend code lives in `app.py`
  - No `static/` folder is used
"""

from __future__ import annotations

import json
import os
import re
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import secrets

from docx import Document
from pypdf import PdfReader

from flask import Flask, jsonify, redirect, render_template, request, session
from werkzeug.security import check_password_hash, generate_password_hash

# Load environment variables from .env if python-dotenv is installed
try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

# Import Boto3 for AWS service integration (DynamoDB, SNS, STS/IAM)
try:
    import boto3
    from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError

    BOTO3_AVAILABLE = True
except ImportError:
    boto3 = None
    BotoCoreError = Exception
    ClientError = Exception
    NoCredentialsError = Exception
    BOTO3_AVAILABLE = False


# ==============================================================================
# 1. APPLICATION & AWS CONFIGURATION
# ==============================================================================

BASE_DIR = Path(__file__).resolve().parent
LOCAL_STORE_PATH = BASE_DIR / "talentai_local_store.json"

app = Flask(__name__, template_folder="templates")
app.config["SECRET_KEY"] = os.getenv("SECRET_KEY", "talentai-dev-secret-key")
app.config["MAX_CONTENT_LENGTH"] = 5 * 1024 * 1024  # 5 MB max resume upload

TALENTAI_MODE = os.getenv("TALENTAI_MODE", "auto").strip().lower()  # auto | aws | local
AWS_REGION = os.getenv("AWS_REGION", "us-east-1").strip()

TABLE_CANDIDATES = os.getenv("DYNAMODB_TABLE_CANDIDATES", "TalentAI_Candidates").strip()
TABLE_JOBS = os.getenv("DYNAMODB_TABLE_JOBS", "TalentAI_JobRequisitions").strip()
TABLE_EVENTS = os.getenv("DYNAMODB_TABLE_EVENTS", "TalentAI_PipelineEvents").strip()
TABLE_SKILLS = os.getenv("DYNAMODB_TABLE_SKILLS", "TalentAI_SkillAnalytics").strip()

SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "").strip()
HIGH_MATCH_THRESHOLD = int(os.getenv("HIGH_MATCH_THRESHOLD", "75"))

# DynamoDB Schema Specification (used for validation, documentation & optional bootstrap)
DYNAMODB_SCHEMA = [
    {
        "table_name": TABLE_CANDIDATES,
        "partition_key": "candidate_id",
        "key_type": "S",
        "purpose": "Stores ingested candidate profiles, extracted skills, match scores, and pipeline status.",
    },
    {
        "table_name": TABLE_JOBS,
        "partition_key": "job_id",
        "key_type": "S",
        "purpose": "Stores open job requisitions with required and preferred skill criteria for matching.",
    },
    {
        "table_name": TABLE_EVENTS,
        "partition_key": "event_id",
        "key_type": "S",
        "purpose": "Stores immutable event-driven pipeline logs (INGESTED, EXTRACTED, MATCHED, SNS_PUBLISHED).",
    },
    {
        "table_name": TABLE_SKILLS,
        "partition_key": "skill_name",
        "key_type": "S",
        "purpose": "Aggregates real-time talent supply vs. job requisition demand per extracted skill.",
    },
]


# ==============================================================================
# 2. TALENT EXTRACTION KNOWLEDGE BASE & NLP ENGINE
# ==============================================================================

SKILL_TAXONOMY: dict[str, list[str]] = {
    "Cloud & AWS": [
        "AWS", "Amazon EC2", "EC2", "DynamoDB", "Amazon SNS", "SNS", "SQS",
        "Lambda", "S3", "IAM", "CloudFormation", "Terraform", "Docker",
        "Kubernetes", "CI/CD", "GitHub Actions", "Jenkins", "Linux", "ECS", "EKS",
    ],
    "Backend & APIs": [
        "Python", "Flask", "Django", "FastAPI", "Boto3", "Node.js", "Express",
        "Java", "Spring Boot", "Go", "REST API", "GraphQL", "Microservices",
        "Gunicorn", "gRPC",
    ],
    "Data & AI/ML": [
        "Machine Learning", "Deep Learning", "NLP", "LLM", "PyTorch",
        "TensorFlow", "Pandas", "NumPy", "Scikit-Learn", "Spark", "Kafka",
        "Airflow", "ETL", "RAG", "LangChain", "OpenCV",
    ],
    "Frontend & UI": [
        "HTML", "CSS", "JavaScript", "TypeScript", "React", "Next.js",
        "Vue", "Tailwind CSS", "Bootstrap", "Responsive Design",
    ],
    "Databases": [
        "PostgreSQL", "MySQL", "MongoDB", "Redis", "Elasticsearch",
        "SQL", "NoSQL", "SQLite",
    ],
    "Leadership & Soft Skills": [
        "System Design", "Agile", "Scrum", "Mentoring", "Architecture",
        "Technical Writing", "Team Leadership", "Problem Solving",
    ],
}

# Canonical aliases so variants like "Amazon DynamoDB" or "JS" normalize cleanly
SKILL_ALIASES: dict[str, str] = {
    "amazon dynamodb": "DynamoDB",
    "amazon sns": "SNS",
    "amazon ec2": "EC2",
    "aws iam": "IAM",
    "postgres": "PostgreSQL",
    "k8s": "Kubernetes",
    "node": "Node.js",
    "nodejs": "Node.js",
    "rest": "REST API",
    "restful": "REST API",
    "ml": "Machine Learning",
    "ai": "AI/ML",
    "natural language processing": "NLP",
}

EDUCATION_PATTERNS = [
    r"\b(?:B\.?Tech|B\.?E\.?|B\.?S\.?|Bachelor(?:'s)?(?:\s+of\s+[A-Za-z\s]+)?)\b",
    r"\b(?:M\.?Tech|M\.?S\.?|M\.?C\.?A\.?|Master(?:'s)?(?:\s+of\s+[A-Za-z\s]+)?)\b",
    r"\b(?:Ph\.?D\.?|Doctorate)\b",
    r"\b(?:MBA)\b",
]

CERTIFICATION_KEYWORDS = [
    "AWS Certified Solutions Architect",
    "AWS Certified Developer",
    "AWS Certified Cloud Practitioner",
    "AWS Certified SysOps Administrator",
    "AWS Certified Machine Learning",
    "Certified Kubernetes Administrator",
    "CKA",
    "HashiCorp Certified Terraform Associate",
    "Google Professional Cloud Architect",
    "Azure Solutions Architect",
]


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def generate_id(prefix: str) -> str:
    """Generate a readable, unique ID (e.g., CAND-4F8A2C)."""
    return f"{prefix}-{uuid.uuid4().hex[:6].upper()}"


def extract_talent_profile(raw_text: str, overrides: dict[str, Any] | None = None) -> dict[str, Any]:
    """
    Parse unstructured resume/profile text and extract structured talent metadata.

    Returns a dictionary containing identity fields, experience years, seniority,
    categorized skills, education, and certifications.
    """
    overrides = overrides or {}
    text = (raw_text or "").strip()
    lines = [line.strip() for line in text.splitlines() if line.strip()]

    # 1. Extract Email & Phone
    email_match = re.search(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", text)
    phone_match = re.search(r"(?:\+?\d{1,3}[\s.-]?)?(?:\(?\d{3}\)?[\s.-]?)?\d{3}[\s.-]?\d{4}", text)

    email = overrides.get("email") or (email_match.group(0) if email_match else "not-provided@talentai.local")
    phone = overrides.get("phone") or (phone_match.group(0).strip() if phone_match else "Not Provided")

    # 2. Extract Full Name (override > explicit "Name:" line > first clean header line)
    full_name = (overrides.get("full_name") or "").strip()
    if not full_name:
        name_label = re.search(r"(?im)^(?:name|candidate)\s*[:\-]\s*(.+)$", text)
        if name_label:
            full_name = name_label.group(1).strip()
        elif lines:
            first_line = re.sub(r"[|#*=]+", " ", lines[0]).strip()
            # Keep first 4 words if line looks like a name header
            if len(first_line.split()) <= 5 and "@" not in first_line:
                full_name = first_line
            else:
                full_name = "Unnamed Candidate"
        else:
            full_name = "Unnamed Candidate"

    # 3. Extract Location
    location = (overrides.get("location") or "").strip()
    if not location:
        loc_match = re.search(r"(?im)^(?:location|city|address)\s*[:\-]\s*(.+)$", text)
        if loc_match:
            location = loc_match.group(1).strip()
        else:
            for city in [
                "Bengaluru", "Bangalore", "Hyderabad", "Pune", "Mumbai", "Chennai",
                "Delhi", "San Francisco", "New York", "Seattle", "Austin", "London", "Remote",
            ]:
                if re.search(rf"\b{re.escape(city)}\b", text, re.IGNORECASE):
                    location = city
                    break
        location = location or "Remote / Unspecified"

    # 4. Extract Target Role
    target_role = (overrides.get("target_role") or "").strip()
    if not target_role:
        role_match = re.search(r"(?im)^(?:role|title|position|headline)\s*[:\-]\s*(.+)$", text)
        if role_match:
            target_role = role_match.group(1).strip()
        elif len(lines) >= 2 and len(lines[1].split()) <= 8 and "@" not in lines[1]:
            target_role = lines[1]
        else:
            target_role = "Cloud & Software Engineer"

    # 5. Extract Years of Experience
    exp_years = overrides.get("experience_years")
    if exp_years in (None, ""):
        exp_matches = re.findall(r"(\d{1,2})\s*\+?\s*(?:years?|yrs?)(?:\s+of\s+experience)?", text, re.IGNORECASE)
        if exp_matches:
            exp_years = max(int(y) for y in exp_matches if int(y) <= 45)
        else:
            # Estimate from year spans like 2020 - 2025 or 2021 - Present
            year_tokens = [int(y) for y in re.findall(r"\b(19\d{2}|20[0-2]\d)\b", text)]
            if len(year_tokens) >= 2:
                exp_years = max(1, min(35, max(year_tokens) - min(year_tokens)))
            else:
                exp_years = 2
    else:
        exp_years = int(float(exp_years))

    if exp_years >= 8:
        seniority = "Lead / Principal"
    elif exp_years >= 5:
        seniority = "Senior"
    elif exp_years >= 2:
        seniority = "Mid-Level"
    else:
        seniority = "Junior / Entry"

    # 6. Extract Categorized Skills
    skill_categories: dict[str, list[str]] = {}
    all_extracted_skills: list[str] = []
    seen_lower: set[str] = set()

    for category, skill_list in SKILL_TAXONOMY.items():
        matched_in_cat: list[str] = []
        for skill in skill_list:
            # Match whole token/phrase safely (handling symbols like C++, Node.js, CI/CD)
            pattern = rf"(?<![A-Za-z0-9]){re.escape(skill)}(?![A-Za-z0-9])"
            if re.search(pattern, text, re.IGNORECASE):
                canonical = SKILL_ALIASES.get(skill.lower(), skill)
                if canonical.lower() not in seen_lower:
                    seen_lower.add(canonical.lower())
                    matched_in_cat.append(canonical)
                    all_extracted_skills.append(canonical)
        if matched_in_cat:
            skill_categories[category] = matched_in_cat

    # 7. Extract Education & Certifications
    education: list[str] = []
    for pat in EDUCATION_PATTERNS:
        for match in re.findall(pat, text, re.IGNORECASE):
            cleaned = " ".join(match.split())
            if cleaned not in education:
                education.append(cleaned)

    certifications: list[str] = []
    for cert in CERTIFICATION_KEYWORDS:
        if re.search(rf"\b{re.escape(cert)}\b", text, re.IGNORECASE):
            certifications.append(cert)

    return {
        "full_name": full_name,
        "email": email,
        "phone": phone,
        "location": location,
        "target_role": target_role,
        "experience_years": exp_years,
        "seniority_level": seniority,
        "extracted_skills": all_extracted_skills,
        "skill_categories": skill_categories,
        "education": education,
        "certifications": certifications,
    }


ACTION_VERBS = {"achieved", "automated", "built", "created", "delivered", "designed", "developed",
                "deployed", "implemented", "improved", "increased", "launched", "led", "managed",
                "optimized", "reduced", "solved"}
SOFT_SKILLS = ["communication", "teamwork", "leadership", "problem solving", "adaptability",
               "time management", "collaboration", "critical thinking", "creativity", "mentoring"]


def score_resume_quality(text: str) -> dict[str, Any]:
    """Rule-based impact, brevity, style and soft-skill scores (0-100) plus their average."""
    lower = text.lower().replace("-", " ")
    words = re.findall(r"[a-z']+", lower)
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]

    # Impact: distinct action verbs and measurable results
    verbs = len(ACTION_VERBS & set(words))
    numbers = len(re.findall(r"\d+(?:\.\d+)?\s*(?:%|percent|users|projects|hours)", lower))
    impact = min(100, verbs * 10 + numbers * 15)

    # Brevity: 250 to 700 words is ideal
    count = len(words)
    if count < 250:
        brevity = round(count / 250 * 100)
    else:
        brevity = max(0, 100 - max(0, count - 700) // 7)

    # Style: standard sections, no first-person pronouns, no very long lines
    sections = sum(s in lower for s in ("education", "skills", "experience", "projects"))
    pronouns = sum(w in ("i", "me", "my") for w in words)
    long_lines = sum(len(ln) > 200 for ln in lines)
    style = max(0, min(100, 40 + sections * 15 - pronouns * 3 - long_lines * 5))

    soft = min(100, sum(s in lower for s in SOFT_SKILLS) * 25)

    scores = {"impact": impact, "brevity": brevity, "style": style, "soft_skills": soft}
    return {"scores": scores, "talent_score": round(sum(scores.values()) / 4)}


def score_candidate_against_jobs(
    extracted_skills: list[str],
    experience_years: int,
    jobs: list[dict[str, Any]],
) -> dict[str, Any]:
    """
    Evaluate an extracted candidate profile against all OPEN job requisitions.

    Weighting:
      - 70% Required Skills overlap
      - 20% Preferred Skills overlap
      - 10% Experience requirement satisfaction
    """
    open_jobs = [j for j in jobs if j.get("status", "OPEN") == "OPEN"]
    if not open_jobs:
        return {
            "best_job_id": None,
            "best_job_title": "No Open Requisitions",
            "match_score": 0,
            "matched_skills": [],
            "missing_skills": [],
        }

    cand_skills_lower = {s.lower(): s for s in extracted_skills}
    best_result = None

    for job in open_jobs:
        req_skills = job.get("required_skills", []) or []
        pref_skills = job.get("preferred_skills", []) or []
        min_exp = int(job.get("min_experience", 0) or 0)

        matched_req = [s for s in req_skills if s.lower() in cand_skills_lower]
        missing_req = [s for s in req_skills if s.lower() not in cand_skills_lower]
        matched_pref = [s for s in pref_skills if s.lower() in cand_skills_lower]

        req_ratio = (len(matched_req) / len(req_skills)) if req_skills else 1.0
        pref_ratio = (len(matched_pref) / len(pref_skills)) if pref_skills else 1.0
        exp_ratio = 1.0 if experience_years >= min_exp else max(0.3, experience_years / max(1, min_exp))

        score = round((req_ratio * 70) + (pref_ratio * 20) + (exp_ratio * 10))
        score = max(0, min(100, score))

        candidate_eval = {
            "best_job_id": job["job_id"],
            "best_job_title": job["title"],
            "match_score": score,
            "matched_skills": list(dict.fromkeys(matched_req + matched_pref)),
            "missing_skills": missing_req,
        }

        if best_result is None or candidate_eval["match_score"] > best_result["match_score"]:
            best_result = candidate_eval

    return best_result


# ==============================================================================
# 3. DYNAMODB & LOCAL JSON STORAGE LAYER (BOTO3 + FALLBACK)
# ==============================================================================

def to_dynamodb_safe(obj: Any) -> Any:
    """Recursively convert floats to Decimal for Boto3 DynamoDB compatibility."""
    if isinstance(obj, float):
        return Decimal(str(obj))
    if isinstance(obj, dict):
        return {k: to_dynamodb_safe(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [to_dynamodb_safe(v) for v in obj]
    return obj


def from_dynamodb_safe(obj: Any) -> Any:
    """Recursively convert DynamoDB Decimals back to int/float for JSON responses."""
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    if isinstance(obj, dict):
        return {k: from_dynamodb_safe(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [from_dynamodb_safe(v) for v in obj]
    return obj


def default_seed_data() -> dict[str, list[dict[str, Any]]]:
    """Create initial realistic seed data for first-run experience."""
    now = utc_now_iso()
    jobs = [
        {
            "job_id": "JOB-AWS-101",
            "title": "Senior Cloud & Event Pipeline Engineer",
            "department": "Platform Engineering",
            "location": "Bengaluru / Hybrid",
            "min_experience": 4,
            "required_skills": ["Python", "AWS", "DynamoDB", "SNS", "EC2", "IAM", "Boto3"],
            "preferred_skills": ["Flask", "Docker", "Terraform", "REST API", "Linux"],
            "status": "OPEN",
            "created_at": now,
        },
        {
            "job_id": "JOB-AI-202",
            "title": "Applied NLP & Talent AI Engineer",
            "department": "AI Systems",
            "location": "Remote",
            "min_experience": 3,
            "required_skills": ["Python", "NLP", "Machine Learning", "LLM", "REST API"],
            "preferred_skills": ["PyTorch", "RAG", "AWS", "FastAPI", "Docker"],
            "status": "OPEN",
            "created_at": now,
        },
        {
            "job_id": "JOB-FS-303",
            "title": "Full-Stack Cloud Developer",
            "department": "Product Engineering",
            "location": "Hyderabad",
            "min_experience": 2,
            "required_skills": ["Python", "Flask", "HTML", "CSS", "JavaScript", "SQL"],
            "preferred_skills": ["AWS", "DynamoDB", "React", "GitHub Actions"],
            "status": "OPEN",
            "created_at": now,
        },
    ]

    sample_resumes = [
        {
            "full_name": "Aarav Sharma",
            "email": "aarav.sharma@cloudmail.dev",
            "phone": "+91-98450-11223",
            "location": "Bengaluru",
            "target_role": "Senior AWS Cloud Engineer",
            "experience_years": 6,
            "raw_resume_text": (
                "Aarav Sharma\n"
                "Senior AWS Cloud & Python Backend Engineer\n"
                "Location: Bengaluru\n"
                "6+ years of experience building event-driven architectures on AWS.\n"
                "Core Skills: Python, Flask, Boto3, AWS, EC2, DynamoDB, SNS, SQS, IAM, Lambda, Docker, Terraform, Linux, REST API.\n"
                "Certifications: AWS Certified Solutions Architect, AWS Certified Developer.\n"
                "Education: B.Tech in Computer Science."
            ),
            "pipeline_status": "SHORTLISTED",
        },
        {
            "full_name": "Meera Nair",
            "email": "meera.nair@aimail.io",
            "phone": "+91-98112-44556",
            "location": "Remote",
            "target_role": "NLP & AI Pipeline Engineer",
            "experience_years": 4,
            "raw_resume_text": (
                "Meera Nair\n"
                "Applied AI & NLP Engineer\n"
                "Location: Remote\n"
                "4 years building document intelligence and talent extraction models.\n"
                "Skills: Python, NLP, Machine Learning, LLM, PyTorch, RAG, LangChain, FastAPI, REST API, Docker, AWS.\n"
                "Education: M.Tech in Data Science."
            ),
            "pipeline_status": "EXTRACTED",
        },
        {
            "full_name": "Rohan Kulkarni",
            "email": "rohan.k@webstack.in",
            "phone": "+91-97654-33210",
            "location": "Hyderabad",
            "target_role": "Full-Stack Developer",
            "experience_years": 3,
            "raw_resume_text": (
                "Rohan Kulkarni\n"
                "Full-Stack Python & Web Developer\n"
                "Location: Hyderabad\n"
                "3 years building responsive dashboards and Flask APIs.\n"
                "Skills: Python, Flask, HTML, CSS, JavaScript, React, PostgreSQL, SQL, AWS, DynamoDB, GitHub Actions.\n"
                "Education: B.E. in Information Technology."
            ),
            "pipeline_status": "EXTRACTED",
        },
    ]

    candidates = []
    events = []
    skill_counts: dict[str, dict[str, Any]] = {}

    for idx, sample in enumerate(sample_resumes, start=1):
        parsed = extract_talent_profile(sample["raw_resume_text"], sample)
        match = score_candidate_against_jobs(parsed["extracted_skills"], parsed["experience_years"], jobs)
        cand_id = f"CAND-SEED0{idx}"
        cand = {
            "candidate_id": cand_id,
            **parsed,
            "raw_resume_text": sample["raw_resume_text"],
            "matched_job_id": match["best_job_id"],
            "matched_job_title": match["best_job_title"],
            "match_score": match["match_score"],
            "matched_skills": match["matched_skills"],
            "missing_skills": match["missing_skills"],
            "pipeline_status": sample["pipeline_status"],
            "sns_message_id": f"sim-sns-{uuid.uuid4().hex[:10]}",
            "created_at": now,
            "updated_at": now,
        }
        candidates.append(cand)

        events.append({
            "event_id": f"EVT-SEED0{idx}",
            "candidate_id": cand_id,
            "candidate_name": cand["full_name"],
            "event_type": "SKILLS_EXTRACTED",
            "stage": "EXTRACTION_AND_MATCH",
            "match_score": cand["match_score"],
            "sns_topic_arn": SNS_TOPIC_ARN or "local-demo-sns-topic",
            "sns_message_id": cand["sns_message_id"],
            "delivery_mode": "LOCAL_DEMO",
            "latency_ms": 18 + idx * 5,
            "summary": f"Extracted {len(cand['extracted_skills'])} skills; matched {cand['matched_job_title']} ({cand['match_score']}%).",
            "created_at": now,
        })

        for cat, sks in cand["skill_categories"].items():
            for sk in sks:
                entry = skill_counts.setdefault(
                    sk,
                    {
                        "skill_name": sk,
                        "category": cat,
                        "candidate_count": 0,
                        "job_demand_count": 0,
                        "last_seen_at": now,
                    },
                )
                entry["candidate_count"] += 1

    for job in jobs:
        for sk in set(job.get("required_skills", []) + job.get("preferred_skills", [])):
            cat = "General"
            for cname, slist in SKILL_TAXONOMY.items():
                if any(s.lower() == sk.lower() for s in slist):
                    cat = cname
                    break
            entry = skill_counts.setdefault(
                sk,
                {
                    "skill_name": sk,
                    "category": cat,
                    "candidate_count": 0,
                    "job_demand_count": 0,
                    "last_seen_at": now,
                },
            )
            entry["job_demand_count"] += 1

    return {
        "candidates": candidates,
        "jobs": jobs,
        "events": events,
        "skills": list(skill_counts.values()),
    }


class PipelineBackend:
    """
    Unified persistence & event bus layer.
    Connects to Amazon DynamoDB, Amazon SNS, AWS IAM/STS via Boto3,
    or runs in Local JSON Demo Mode when AWS credentials/tables are not yet configured.
    """

    def __init__(self) -> None:
        self.mode = "local"
        self.aws_connected = False
        self.aws_error: str | None = None
        self.caller_identity: dict[str, Any] | None = None
        self.dynamodb = None
        self.sns = None
        self.sts = None
        self.tables: dict[str, Any] = {}
        self.table_statuses: dict[str, str] = {}
        self._refresh_aws_connection()

    def _refresh_aws_connection(self) -> None:
        """Attempt to initialize Boto3 clients and verify DynamoDB tables + IAM identity."""
        self.aws_error = None
        self.caller_identity = None
        self.table_statuses = {}

        if TALENTAI_MODE == "local":
            self.mode = "local"
            self.aws_connected = False
            self._ensure_local_store()
            return

        if not BOTO3_AVAILABLE:
            self.aws_error = "Boto3 is not installed. Run `pip install boto3` to enable AWS mode."
            if TALENTAI_MODE == "aws":
                raise RuntimeError(self.aws_error)
            self.mode = "local"
            self.aws_connected = False
            self._ensure_local_store()
            return

        try:
            self.sts = boto3.client("sts", region_name=AWS_REGION)
            identity = self.sts.get_caller_identity()
            self.caller_identity = {
                "account": identity.get("Account"),
                "arn": identity.get("Arn"),
                "user_id": identity.get("UserId"),
            }

            self.dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
            self.sns = boto3.client("sns", region_name=AWS_REGION)

            table_map = {
                "candidates": TABLE_CANDIDATES,
                "jobs": TABLE_JOBS,
                "events": TABLE_EVENTS,
                "skills": TABLE_SKILLS,
            }
            all_active = True
            for key, tname in table_map.items():
                tbl = self.dynamodb.Table(tname)
                try:
                    status = tbl.table_status
                    self.tables[key] = tbl
                    self.table_statuses[tname] = status
                except Exception as tex:
                    all_active = False
                    self.table_statuses[tname] = f"MISSING ({type(tex).__name__})"

            if all_active:
                self.mode = "aws"
                self.aws_connected = True
            else:
                self.aws_error = (
                    "IAM identity verified, but one or more DynamoDB tables do not exist yet. "
                    "Create them in AWS Console or run `python app.py --init-aws`."
                )
                if TALENTAI_MODE == "aws":
                    self.mode = "aws"
                    self.aws_connected = False
                else:
                    self.mode = "local"
                    self.aws_connected = False
                    self._ensure_local_store()

        except (NoCredentialsError, BotoCoreError, ClientError, Exception) as exc:
            self.aws_error = str(exc)
            if TALENTAI_MODE == "aws":
                self.mode = "aws"
                self.aws_connected = False
            else:
                self.mode = "local"
                self.aws_connected = False
                self._ensure_local_store()

    # ------------------------------------------------------------------
    # Local JSON Persistence Helpers (Demo / Offline Mode)
    # ------------------------------------------------------------------
    def _ensure_local_store(self) -> None:
        if not LOCAL_STORE_PATH.exists():
            LOCAL_STORE_PATH.write_text(json.dumps(default_seed_data(), indent=2), encoding="utf-8")

    def _read_local(self) -> dict[str, list[dict[str, Any]]]:
        self._ensure_local_store()
        return json.loads(LOCAL_STORE_PATH.read_text(encoding="utf-8"))

    def _write_local(self, data: dict[str, list[dict[str, Any]]]) -> None:
        LOCAL_STORE_PATH.write_text(json.dumps(data, indent=2), encoding="utf-8")

    # ------------------------------------------------------------------
    # DynamoDB Table Bootstrap (Optional CLI/API Helper)
    # ------------------------------------------------------------------
    def bootstrap_tables(self) -> dict[str, str]:
        """Create the 4 required DynamoDB tables via Boto3 if IAM permissions allow."""
        if not BOTO3_AVAILABLE:
            raise RuntimeError("Boto3 is not installed.")
        ddb_client = boto3.client("dynamodb", region_name=AWS_REGION)
        existing = ddb_client.list_tables().get("TableNames", [])
        results: dict[str, str] = {}

        for spec in DYNAMODB_SCHEMA:
            tname = spec["table_name"]
            pk = spec["partition_key"]
            if tname in existing:
                results[tname] = "ALREADY_EXISTS"
                continue
            ddb_client.create_table(
                TableName=tname,
                KeySchema=[{"AttributeName": pk, "KeyType": "HASH"}],
                AttributeDefinitions=[{"AttributeName": pk, "AttributeType": spec["key_type"]}],
                BillingMode="PAY_PER_REQUEST",
            )
            waiter = ddb_client.get_waiter("table_exists")
            waiter.wait(TableName=tname)
            results[tname] = "CREATED"

        self._refresh_aws_connection()
        # Seed default jobs if empty
        if self.mode == "aws" and not self.list_jobs():
            for job in default_seed_data()["jobs"]:
                self.put_job(job)
        return results

    # ------------------------------------------------------------------
    # CRUD Operations (Routes seamlessly to DynamoDB or Local Store)
    # ------------------------------------------------------------------
    def list_candidates(self) -> list[dict[str, Any]]:
        if self.mode == "aws":
            resp = self.tables["candidates"].scan()
            items = [from_dynamodb_safe(i) for i in resp.get("Items", [])]
        else:
            items = self._read_local().get("candidates", [])
        return sorted(items, key=lambda x: x.get("created_at", ""), reverse=True)

    def get_candidate(self, candidate_id: str) -> dict[str, Any] | None:
        if self.mode == "aws":
            resp = self.tables["candidates"].get_item(Key={"candidate_id": candidate_id})
            item = resp.get("Item")
            return from_dynamodb_safe(item) if item else None
        for item in self._read_local().get("candidates", []):
            if item["candidate_id"] == candidate_id:
                return item
        return None

    def put_candidate(self, candidate: dict[str, Any]) -> None:
        if self.mode == "aws":
            self.tables["candidates"].put_item(Item=to_dynamodb_safe(candidate))
        else:
            data = self._read_local()
            data["candidates"] = [c for c in data["candidates"] if c["candidate_id"] != candidate["candidate_id"]]
            data["candidates"].append(candidate)
            self._write_local(data)

    def delete_candidate(self, candidate_id: str) -> bool:
        if self.mode == "aws":
            self.tables["candidates"].delete_item(Key={"candidate_id": candidate_id})
            return True
        data = self._read_local()
        before = len(data["candidates"])
        data["candidates"] = [c for c in data["candidates"] if c["candidate_id"] != candidate_id]
        self._write_local(data)
        return len(data["candidates"]) < before

    def list_jobs(self) -> list[dict[str, Any]]:
        if self.mode == "aws":
            resp = self.tables["jobs"].scan()
            items = [from_dynamodb_safe(i) for i in resp.get("Items", [])]
        else:
            items = self._read_local().get("jobs", [])
        return sorted(items, key=lambda x: x.get("created_at", ""), reverse=True)

    def put_job(self, job: dict[str, Any]) -> None:
        if self.mode == "aws":
            self.tables["jobs"].put_item(Item=to_dynamodb_safe(job))
        else:
            data = self._read_local()
            data["jobs"] = [j for j in data["jobs"] if j["job_id"] != job["job_id"]]
            data["jobs"].append(job)
            self._write_local(data)

    def delete_job(self, job_id: str) -> bool:
        if self.mode == "aws":
            self.tables["jobs"].delete_item(Key={"job_id": job_id})
            return True
        data = self._read_local()
        before = len(data["jobs"])
        data["jobs"] = [j for j in data["jobs"] if j["job_id"] != job_id]
        self._write_local(data)
        return len(data["jobs"]) < before

    def list_events(self, limit: int = 50) -> list[dict[str, Any]]:
        if self.mode == "aws":
            resp = self.tables["events"].scan()
            items = [from_dynamodb_safe(i) for i in resp.get("Items", [])]
        else:
            items = self._read_local().get("events", [])
        return sorted(items, key=lambda x: x.get("created_at", ""), reverse=True)[:limit]

    def put_event(self, event: dict[str, Any]) -> None:
        if self.mode == "aws":
            self.tables["events"].put_item(Item=to_dynamodb_safe(event))
        else:
            data = self._read_local()
            data["events"].append(event)
            self._write_local(data)

    def list_skills(self) -> list[dict[str, Any]]:
        if self.mode == "aws":
            resp = self.tables["skills"].scan()
            items = [from_dynamodb_safe(i) for i in resp.get("Items", [])]
        else:
            items = self._read_local().get("skills", [])
        return sorted(items, key=lambda x: (x.get("candidate_count", 0) + x.get("job_demand_count", 0)), reverse=True)

    def increment_skill_counts(self, skill_categories: dict[str, list[str]], count_field: str = "candidate_count") -> None:
        """Update TalentAI_SkillAnalytics counts for extracted candidate skills or job skills."""
        now = utc_now_iso()
        if self.mode == "aws":
            tbl = self.tables["skills"]
            for cat, skills in skill_categories.items():
                for sk in skills:
                    tbl.update_item(
                        Key={"skill_name": sk},
                        UpdateExpression=(
                            f"SET category = if_not_exists(category, :cat), "
                            f"last_seen_at = :now "
                            f"ADD {count_field} :inc"
                        ),
                        ExpressionAttributeValues={
                            ":cat": cat,
                            ":now": now,
                            ":inc": Decimal(1),
                        },
                    )
        else:
            data = self._read_local()
            skill_map = {s["skill_name"]: s for s in data.get("skills", [])}
            for cat, skills in skill_categories.items():
                for sk in skills:
                    entry = skill_map.setdefault(
                        sk,
                        {
                            "skill_name": sk,
                            "category": cat,
                            "candidate_count": 0,
                            "job_demand_count": 0,
                            "last_seen_at": now,
                        },
                    )
                    entry[count_field] = int(entry.get(count_field, 0)) + 1
                    entry["last_seen_at"] = now
            data["skills"] = list(skill_map.values())
            self._write_local(data)

    # ------------------------------------------------------------------
    # Amazon SNS Event Publisher
    # ------------------------------------------------------------------
    def publish_sns_event(self, event_type: str, subject: str, payload: dict[str, Any]) -> dict[str, Any]:
        """
        Publish an event-driven notification to Amazon SNS.
        Returns delivery metadata including sns_message_id and delivery_mode.
        """
        message_body = {
            "source": "TalentAI.Pipeline",
            "event_type": event_type,
            "timestamp": utc_now_iso(),
            "region": AWS_REGION,
            "payload": payload,
        }

        if self.mode == "aws" and self.sns and SNS_TOPIC_ARN:
            try:
                response = self.sns.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Subject=subject[:100],
                    Message=json.dumps(message_body, indent=2),
                    MessageAttributes={
                        "event_type": {"DataType": "String", "StringValue": event_type},
                    },
                )
                return {
                    "sns_message_id": response.get("MessageId"),
                    "delivery_mode": "AWS_SNS_LIVE",
                    "sns_topic_arn": SNS_TOPIC_ARN,
                }
            except Exception as exc:
                return {
                    "sns_message_id": f"sns-error-{uuid.uuid4().hex[:8]}",
                    "delivery_mode": "AWS_SNS_ERROR",
                    "sns_topic_arn": SNS_TOPIC_ARN,
                    "error": str(exc),
                }

        return {
            "sns_message_id": f"sim-sns-{uuid.uuid4().hex[:10]}",
            "delivery_mode": "LOCAL_SIMULATED" if self.mode == "local" else "SNS_TOPIC_NOT_SET",
            "sns_topic_arn": SNS_TOPIC_ARN or "arn:aws:sns:region:account:talentai-pipeline-events (not set)",
        }

    def subscribe_sns_email(self, email: str) -> dict[str, Any]:
        """Subscribe an email address to the configured Amazon SNS topic."""
        if self.mode == "aws" and self.sns and SNS_TOPIC_ARN:
            resp = self.sns.subscribe(
                TopicArn=SNS_TOPIC_ARN,
                Protocol="email",
                Endpoint=email,
                ReturnSubscriptionArn=True,
            )
            return {
                "status": "pending_confirmation",
                "subscription_arn": resp.get("SubscriptionArn"),
                "message": f"Confirmation email sent to {email} via Amazon SNS.",
            }
        return {
            "status": "simulated",
            "subscription_arn": f"sim:subscription:{uuid.uuid4().hex[:8]}",
            "message": f"Demo Mode: Email {email} recorded locally. Configure AWS + SNS_TOPIC_ARN for live emails.",
        }

    def get_ec2_metadata(self) -> dict[str, Any]:
        """Detect if running on Amazon EC2 using IMDSv2 (with fast 0.3s timeout)."""
        base = "http://169.254.169.254/latest"
        try:
            token_req = urllib.request.Request(
                f"{base}/api/token",
                method="PUT",
                headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"},
            )
            with urllib.request.urlopen(token_req, timeout=0.3) as resp:
                token = resp.read().decode("utf-8")

            def _meta(path: str) -> str:
                req = urllib.request.Request(
                    f"{base}/meta-data/{path}",
                    headers={"X-aws-ec2-metadata-token": token},
                )
                with urllib.request.urlopen(req, timeout=0.3) as r:
                    return r.read().decode("utf-8")

            return {
                "on_ec2": True,
                "instance_id": _meta("instance-id"),
                "instance_type": _meta("instance-type"),
                "availability_zone": _meta("placement/availability-zone"),
            }
        except (urllib.error.URLError, TimeoutError, Exception):
            return {
                "on_ec2": False,
                "environment": "Local / Non-EC2 Host",
            }


backend = PipelineBackend()


# ==============================================================================
# 4. EVENT-DRIVEN PIPELINE ORCHESTRATOR
# ==============================================================================

def run_talent_extraction_pipeline(raw_text: str, overrides: dict[str, Any] | None = None) -> dict[str, Any]:
    """
    Execute the 4-stage Event-Driven Talent Extraction Pipeline:
      Stage 1: Ingestion & INGESTED Event
      Stage 2: NLP Skill & Profile Extraction
      Stage 3: DynamoDB Persistence + Job Match Scoring
      Stage 4: Amazon SNS Event Publication (with High-Match Priority Alert)
    """
    started = time.perf_counter()
    now = utc_now_iso()
    cand_id = generate_id("CAND")

    # Stage 1: Emit INGESTED event
    ingest_sns = backend.publish_sns_event(
        event_type="CANDIDATE_INGESTED",
        subject=f"[TalentAI] New Candidate Profile Ingested ({cand_id})",
        payload={"candidate_id": cand_id, "text_length": len(raw_text)},
    )
    backend.put_event({
        "event_id": generate_id("EVT"),
        "candidate_id": cand_id,
        "candidate_name": (overrides or {}).get("full_name") or "Incoming Profile",
        "event_type": "CANDIDATE_INGESTED",
        "stage": "STAGE_1_INGESTION",
        "match_score": 0,
        "sns_topic_arn": ingest_sns["sns_topic_arn"],
        "sns_message_id": ingest_sns["sns_message_id"],
        "delivery_mode": ingest_sns["delivery_mode"],
        "latency_ms": round((time.perf_counter() - started) * 1000, 2),
        "summary": f"Accepted {len(raw_text)} chars into extraction queue.",
        "created_at": now,
    })

    # Stage 2: Extract skills, identity, experience, education, certs
    parsed = extract_talent_profile(raw_text, overrides)
    jobs = backend.list_jobs()
    match = score_candidate_against_jobs(parsed["extracted_skills"], parsed["experience_years"], jobs)

    is_high_match = match["match_score"] >= HIGH_MATCH_THRESHOLD
    pipeline_status = "SHORTLISTED" if is_high_match else "EXTRACTED"

    # Stage 3: Save candidate & update skill analytics in DynamoDB
    candidate_record = {
        "candidate_id": cand_id,
        **parsed,
        "raw_resume_text": raw_text,
        **score_resume_quality(raw_text),
        "matched_job_id": match["best_job_id"],
        "matched_job_title": match["best_job_title"],
        "match_score": match["match_score"],
        "matched_skills": match["matched_skills"],
        "missing_skills": match["missing_skills"],
        "pipeline_status": pipeline_status,
        "created_at": now,
        "updated_at": now,
    }

    # Stage 4: Publish Extraction & High-Match SNS Events
    event_type = "HIGH_MATCH_ALERT" if is_high_match else "SKILLS_EXTRACTED"
    extract_sns = backend.publish_sns_event(
        event_type=event_type,
        subject=f"[TalentAI] {event_type}: {parsed['full_name']} ({match['match_score']}% match)",
        payload={
            "candidate_id": cand_id,
            "full_name": parsed["full_name"],
            "target_role": parsed["target_role"],
            "experience_years": parsed["experience_years"],
            "extracted_skills": parsed["extracted_skills"],
            "matched_job_title": match["best_job_title"],
            "match_score": match["match_score"],
            "pipeline_status": pipeline_status,
        },
    )
    candidate_record["sns_message_id"] = extract_sns["sns_message_id"]

    backend.put_candidate(candidate_record)
    if parsed["skill_categories"]:
        backend.increment_skill_counts(parsed["skill_categories"], count_field="candidate_count")

    total_latency_ms = round((time.perf_counter() - started) * 1000, 2)
    extraction_event = {
        "event_id": generate_id("EVT"),
        "candidate_id": cand_id,
        "candidate_name": parsed["full_name"],
        "event_type": event_type,
        "stage": "STAGE_4_SNS_NOTIFY",
        "match_score": match["match_score"],
        "sns_topic_arn": extract_sns["sns_topic_arn"],
        "sns_message_id": extract_sns["sns_message_id"],
        "delivery_mode": extract_sns["delivery_mode"],
        "latency_ms": total_latency_ms,
        "summary": (
            f"Extracted {len(parsed['extracted_skills'])} skills; matched {match['best_job_title']} "
            f"at {match['match_score']}% ({pipeline_status})."
        ),
        "created_at": utc_now_iso(),
    }
    backend.put_event(extraction_event)

    return {
        "candidate": candidate_record,
        "stages": [
            {"stage": "1. Event Ingestion", "status": "COMPLETED", "sns_message_id": ingest_sns["sns_message_id"]},
            {"stage": "2. NLP Talent Extraction", "status": "COMPLETED", "skills_found": len(parsed["extracted_skills"])},
            {"stage": "3. DynamoDB Storage & Scoring", "status": "COMPLETED", "match_score": match["match_score"]},
            {"stage": "4. Amazon SNS Notification", "status": extract_sns["delivery_mode"], "event_type": event_type},
        ],
        "event": extraction_event,
    }


# ==============================================================================
# 5. HTML PAGE ROUTES (ALL TEMPLATES INSIDE templates/)
# ==============================================================================

@app.route("/")
def index_page():
    return render_template("index.html")


@app.route("/pipeline")
def pipeline_page():
    return redirect("/candidates")  # candidates upload resumes themselves


@app.route("/candidates")
def candidates_page():
    return render_template("candidates.html")


@app.route("/board")
def board_page():
    return render_template("board.html")


@app.route("/jobs")
def jobs_page():
    return render_template("jobs.html")


@app.route("/aws")
def aws_page():
    return render_template("aws_architecture.html")


# ==============================================================================
# 6. REST API ENDPOINTS
# ==============================================================================

@app.route("/health", methods=["GET"])
def health_check():
    """Health check endpoint for Amazon EC2 Target Group / Load Balancer."""
    return jsonify({
        "status": "healthy",
        "service": "TalentAI-Pipeline",
        "mode": backend.mode,
        "aws_connected": backend.aws_connected,
        "timestamp": utc_now_iso(),
    }), 200


@app.route("/api/dashboard", methods=["GET"])
def api_dashboard():
    candidates = backend.list_candidates()
    jobs = backend.list_jobs()
    events = backend.list_events(limit=15)
    skills = backend.list_skills()[:12]

    shortlisted = sum(1 for c in candidates if c.get("pipeline_status") == "SHORTLISTED")
    avg_match = round(sum(c.get("match_score", 0) for c in candidates) / len(candidates), 1) if candidates else 0

    return jsonify({
        "mode": backend.mode,
        "aws_connected": backend.aws_connected,
        "kpis": {
            "total_candidates": len(candidates),
            "shortlisted_count": shortlisted,
            "open_jobs": sum(1 for j in jobs if j.get("status") == "OPEN"),
            "total_events": len(backend.list_events(limit=200)),
            "avg_match_score": avg_match,
        },
        "recent_candidates": candidates[:5],
        "recent_events": events,
        "top_skills": skills,
    })


@app.route("/api/pipeline/ingest", methods=["POST"])
def api_ingest_pipeline():
    """
    Accepts either JSON payload or multipart/form-data (with optional .txt/.md/.json resume file),
    runs the event-driven talent extraction pipeline, persists to DynamoDB, and fires SNS events.
    """
    overrides: dict[str, Any] = {}
    raw_text = ""

    if request.content_type and "multipart/form-data" in request.content_type:
        raw_text = request.form.get("raw_text", "")
        for field in ["full_name", "email", "phone", "location", "target_role", "experience_years"]:
            if request.form.get(field):
                overrides[field] = request.form.get(field)
        uploaded = request.files.get("resume_file")
        if uploaded and uploaded.filename:
            if Path(uploaded.filename).suffix.lower() in (".pdf", ".docx"):
                decoded, error = read_resume(uploaded)
                if error:
                    return jsonify({"error": error}), 400
            else:
                decoded = uploaded.read().decode("utf-8", errors="ignore")
            raw_text = f"{decoded}\n{raw_text}".strip()
    else:
        body = request.get_json(silent=True) or {}
        raw_text = body.get("raw_text", "")
        for field in ["full_name", "email", "phone", "location", "target_role", "experience_years"]:
            if body.get(field) not in (None, ""):
                overrides[field] = body.get(field)

    if len(raw_text.strip()) < 15:
        return jsonify({"error": "Please provide at least 15 characters of resume or profile text."}), 400

    result = run_talent_extraction_pipeline(raw_text, overrides)
    uploaded = request.files.get("resume_file")
    if uploaded and uploaded.filename:
        save_resume_to_s3(uploaded, result["candidate"])
    return jsonify(result), 201


@app.route("/api/candidates", methods=["GET"])
def api_list_candidates():
    candidates = backend.list_candidates()
    status_filter = request.args.get("status", "").strip().upper()
    query = request.args.get("q", "").strip().lower()
    min_score = int(request.args.get("min_score", "0") or 0)

    if status_filter and status_filter != "ALL":
        candidates = [c for c in candidates if c.get("pipeline_status") == status_filter]
    if min_score > 0:
        candidates = [c for c in candidates if c.get("match_score", 0) >= min_score]
    if query:
        candidates = [
            c for c in candidates
            if query in c.get("full_name", "").lower()
            or query in c.get("target_role", "").lower()
            or any(query in s.lower() for s in c.get("extracted_skills", []))
        ]

    return jsonify({"candidates": candidates, "count": len(candidates)})


@app.route("/api/candidates/<candidate_id>/status", methods=["PATCH"])
def api_update_candidate_status(candidate_id: str):
    cand = backend.get_candidate(candidate_id)
    if not cand:
        return jsonify({"error": "Candidate not found"}), 404

    body = request.get_json(silent=True) or {}
    new_status = (body.get("pipeline_status") or "").upper()
    if new_status not in {"INGESTED", "EXTRACTED", "SHORTLISTED", "ARCHIVED"}:
        return jsonify({"error": "Invalid pipeline_status"}), 400

    cand["pipeline_status"] = new_status
    cand["updated_at"] = utc_now_iso()
    backend.put_candidate(cand)

    sns_res = backend.publish_sns_event(
        event_type=f"CANDIDATE_{new_status}",
        subject=f"[TalentAI] Candidate {cand['full_name']} marked {new_status}",
        payload={"candidate_id": candidate_id, "full_name": cand["full_name"], "status": new_status},
    )
    backend.put_event({
        "event_id": generate_id("EVT"),
        "candidate_id": candidate_id,
        "candidate_name": cand["full_name"],
        "event_type": f"CANDIDATE_{new_status}",
        "stage": "RECRUITER_ACTION",
        "match_score": cand.get("match_score", 0),
        "sns_topic_arn": sns_res["sns_topic_arn"],
        "sns_message_id": sns_res["sns_message_id"],
        "delivery_mode": sns_res["delivery_mode"],
        "latency_ms": 5,
        "summary": f"Status updated to {new_status} and SNS notification dispatched.",
        "created_at": utc_now_iso(),
    })

    return jsonify({"candidate": cand, "sns": sns_res})


@app.route("/api/candidates/<candidate_id>", methods=["DELETE"])
def api_delete_candidate(candidate_id: str):
    deleted = backend.delete_candidate(candidate_id)
    if not deleted:
        return jsonify({"error": "Candidate not found"}), 404
    return jsonify({"deleted": candidate_id})


@app.route("/api/jobs", methods=["GET", "POST"])
def api_jobs():
    if request.method == "GET":
        return jsonify({"jobs": backend.list_jobs()})

    body = request.get_json(silent=True) or {}
    title = (body.get("title") or "").strip()
    if not title:
        return jsonify({"error": "Job title is required."}), 400

    req_skills = [s.strip() for s in (body.get("required_skills") or []) if s.strip()]
    pref_skills = [s.strip() for s in (body.get("preferred_skills") or []) if s.strip()]

    job = {
        "job_id": generate_id("JOB"),
        "title": title,
        "department": (body.get("department") or "Engineering").strip(),
        "location": (body.get("location") or "Remote").strip(),
        "min_experience": int(body.get("min_experience") or 2),
        "required_skills": req_skills,
        "preferred_skills": pref_skills,
        "status": "OPEN",
        "created_at": utc_now_iso(),
    }
    backend.put_job(job)

    all_job_skills = req_skills + pref_skills
    if all_job_skills:
        backend.increment_skill_counts({"Job Demand": all_job_skills}, count_field="job_demand_count")

    # Re-score existing candidates against updated job pool
    all_jobs = backend.list_jobs()
    for cand in backend.list_candidates():
        match = score_candidate_against_jobs(
            cand.get("extracted_skills", []),
            int(cand.get("experience_years", 0)),
            all_jobs,
        )
        cand["matched_job_id"] = match["best_job_id"]
        cand["matched_job_title"] = match["best_job_title"]
        cand["match_score"] = match["match_score"]
        cand["matched_skills"] = match["matched_skills"]
        cand["missing_skills"] = match["missing_skills"]
        cand["updated_at"] = utc_now_iso()
        backend.put_candidate(cand)

    return jsonify({"job": job}), 201


@app.route("/api/jobs/<job_id>", methods=["DELETE"])
def api_delete_job(job_id: str):
    if not backend.delete_job(job_id):
        return jsonify({"error": "Job not found"}), 404
    return jsonify({"deleted": job_id})


@app.route("/api/events", methods=["GET"])
def api_events():
    return jsonify({"events": backend.list_events(limit=60)})


@app.route("/api/skills", methods=["GET"])
def api_skills():
    return jsonify({"skills": backend.list_skills()})


@app.route("/api/aws/status", methods=["GET"])
def api_aws_status():
    return jsonify({
        "mode": backend.mode,
        "configured_mode": TALENTAI_MODE,
        "boto3_installed": BOTO3_AVAILABLE,
        "aws_connected": backend.aws_connected,
        "aws_region": AWS_REGION,
        "aws_error": backend.aws_error,
        "iam_identity": backend.caller_identity,
        "sns_topic_arn": SNS_TOPIC_ARN or None,
        "dynamodb_schema": DYNAMODB_SCHEMA,
        "table_statuses": backend.table_statuses,
        "ec2_metadata": backend.get_ec2_metadata(),
    })


@app.route("/api/aws/refresh", methods=["POST"])
def api_aws_refresh():
    backend._refresh_aws_connection()
    return api_aws_status()


@app.route("/api/aws/bootstrap", methods=["POST"])
def api_aws_bootstrap():
    try:
        results = backend.bootstrap_tables()
        return jsonify({"results": results, "mode": backend.mode, "aws_connected": backend.aws_connected})
    except Exception as exc:
        return jsonify({"error": str(exc)}), 400


@app.route("/api/aws/sns/subscribe", methods=["POST"])
def api_sns_subscribe():
    body = request.get_json(silent=True) or {}
    email = (body.get("email") or "").strip()
    if "@" not in email:
        return jsonify({"error": "Please enter a valid email address."}), 400
    try:
        return jsonify(backend.subscribe_sns_email(email))
    except Exception as exc:
        return jsonify({"error": str(exc)}), 400


@app.route("/api/aws/sns/test", methods=["POST"])
def api_sns_test():
    res = backend.publish_sns_event(
        event_type="PIPELINE_TEST_PING",
        subject="[TalentAI] SNS Event Bus Test Ping",
        payload={"message": "Manual test notification triggered from AWS Console page."},
    )
    backend.put_event({
        "event_id": generate_id("EVT"),
        "candidate_id": "SYSTEM",
        "candidate_name": "SNS Test Ping",
        "event_type": "PIPELINE_TEST_PING",
        "stage": "AWS_DIAGNOSTICS",
        "match_score": 100,
        "sns_topic_arn": res["sns_topic_arn"],
        "sns_message_id": res["sns_message_id"],
        "delivery_mode": res["delivery_mode"],
        "latency_ms": 12,
        "summary": "Manual test notification published to SNS event bus.",
        "created_at": utc_now_iso(),
    })
    return jsonify(res)


# ==============================================================================
# 7. ENTRY POINT (LOCAL DEV & EC2 DEPLOYMENT)
# ==============================================================================

# ---------------- Accounts: separate HR and candidate login ----------------
USERS_PATH = BASE_DIR / "talentai_users.json"


def local_secret(name: str) -> str:
    """Use a strong value from .env, else generate one and keep it on disk."""
    value = os.getenv(name, "")
    if len(value) >= 12 and not any(w in value.lower() for w in ("change", "secret", "example", "your")):
        return value
    path = BASE_DIR / f".{name.lower()}"
    if not path.exists():
        path.write_text(secrets.token_urlsafe(24), encoding="utf-8")
    return path.read_text(encoding="utf-8").strip()


app.config["SECRET_KEY"] = local_secret("SECRET_KEY")
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
HR_CODE = local_secret("HR_SIGNUP_CODE")


TABLE_USERS = os.getenv("DYNAMODB_TABLE_USERS", "TalentAI_Users")
DYNAMODB_SCHEMA.append({"table_name": TABLE_USERS, "partition_key": "email", "key_type": "S"})


def get_user(email: str) -> dict | None:
    if not email:
        return None
    if backend.mode == "aws":
        return backend.dynamodb.Table(TABLE_USERS).get_item(Key={"email": email}, ConsistentRead=True).get("Item")
    return json.loads(USERS_PATH.read_text(encoding="utf-8")).get(email) if USERS_PATH.exists() else None


def save_user(email: str, user: dict) -> None:
    if backend.mode == "aws":
        backend.dynamodb.Table(TABLE_USERS).put_item(Item={**user, "email": email})
        return
    users = json.loads(USERS_PATH.read_text(encoding="utf-8")) if USERS_PATH.exists() else {}
    users[email] = user
    USERS_PATH.write_text(json.dumps(users, indent=2), encoding="utf-8")


@app.before_request
def require_login():
    path = request.path
    if path == "/health" or path.startswith(("/login/", "/signup/")) or path == "/logout":
        return None
    role = (get_user(session.get("email", "")) or {}).get("role")
    if not role:
        return (jsonify({"error": "Please sign in."}), 401) if path.startswith("/api/") else redirect("/login/user")
    if role == "user" and path != "/portal":
        return (jsonify({"error": "HR access only."}), 403) if path.startswith("/api/") else redirect("/portal")
    return None


@app.route("/<any(login,signup):mode>/<any(hr,user):role>", methods=["GET", "POST"])
def auth_page(mode: str, role: str):
    error = ""
    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        user = get_user(email)
        if mode == "login":
            if not user or user["role"] != role or not check_password_hash(user["hash"], password):
                error = "Email or password is incorrect for this sign-in."
        elif role == "hr" and not secrets.compare_digest(request.form.get("code", "").encode(), HR_CODE.encode()):
            error = "That HR invite code is not valid."
        elif "@" not in email or len(password) < 8:
            error = "Enter a valid email and a password of at least 8 characters."
        elif user:
            error = "An account with this email already exists. Sign in instead."
        else:
            save_user(email, {"role": role, "name": request.form.get("name", "").strip(),
                              "hash": generate_password_hash(password), "candidates": []})
        if not error:
            session.clear()
            session["email"] = email
            return redirect("/" if role == "hr" else "/portal")
    return render_template("auth.html", mode=mode, role=role, error=error)


@app.route("/logout", methods=["POST"])
def logout():
    session.clear()
    return redirect("/login/user")


S3_BUCKET = os.getenv("S3_BUCKET_NAME", "").strip()


def save_resume_to_s3(file, candidate: dict) -> None:
    """Store the original resume in S3 and record its key on the candidate."""
    if backend.mode != "aws" or not S3_BUCKET:
        return
    ext = Path(file.filename).suffix.lower()
    key = f"resumes/{candidate['candidate_id']}{ext}"
    try:
        file.stream.seek(0)
        boto3.client("s3", region_name=AWS_REGION).upload_fileobj(file.stream, S3_BUCKET, key)
    except Exception as exc:
        app.logger.error("S3 upload failed: %s", exc)
        return
    candidate["resume_s3_key"] = key
    backend.put_candidate(candidate)


def read_resume(file) -> tuple[str, str]:
    """Return (text, error) for an uploaded PDF, DOCX or TXT resume."""
    if not file or not file.filename:
        return "", "Choose a resume file first."
    ext = Path(file.filename).suffix.lower()
    try:
        if ext == ".pdf":
            text = "\n".join(page.extract_text() or "" for page in PdfReader(file.stream).pages[:10])
        elif ext == ".docx":
            doc = Document(file.stream)
            cells = [c.text for t in doc.tables for r in t.rows for c in r.cells]
            text = "\n".join([p.text for p in doc.paragraphs] + cells)
        elif ext == ".txt":
            text = file.read().decode("utf-8", errors="ignore")
        else:
            return "", "Upload a PDF, DOCX or TXT file."
    except Exception:
        return "", "That file could not be read. Try saving it again as a PDF."
    text = text.strip()[:20000]
    if len(text) < 15:
        return "", "No text found in that file. Scanned image resumes are not supported."
    return text, ""


@app.route("/portal", methods=["GET", "POST"])
def portal():
    email = session["email"]
    user = get_user(email)
    if user["role"] != "user":
        return redirect("/")
    error = ""
    if request.method == "POST":
        text, error = read_resume(request.files.get("resume_file"))
        if not error:
            result = run_talent_extraction_pipeline(text, {"email": email, "full_name": user["name"]})
            save_resume_to_s3(request.files["resume_file"], result["candidate"])
            user["candidates"].append(result["candidate"]["candidate_id"])
            save_user(email, user)
            return redirect("/portal")
    mine = [c for c in map(backend.get_candidate, user["candidates"]) if c]
    jobs = [j for j in backend.list_jobs() if j.get("status") == "OPEN"]
    return render_template("portal.html", name=user["name"], applications=mine, jobs=jobs, error=error)


if __name__ == "__main__":
    import sys

    if "--init-aws" in sys.argv:
        print("[TalentAI] Initializing DynamoDB tables via Boto3...")
        print(json.dumps(backend.bootstrap_tables(), indent=2))
        sys.exit(0)

    port = int(os.getenv("PORT", "5000"))
    debug_mode = os.getenv("FLASK_ENV", "development") == "development"
    print(f"[TalentAI] Starting Event-Driven Talent Extraction Pipeline on port {port} (mode={backend.mode})")
    print(f"[TalentAI] HR invite code: {HR_CODE}")
    app.run(host="0.0.0.0", port=port, debug=debug_mode)
