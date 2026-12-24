"""
BloodBridge - Centralized Blood Bank, Donor & Emergency Request Coordination Platform
Single-file Flask backend supporting:
  - Local Demo Mode: Thread-safe atomic JSON persistence in instance/demo_data.json
                     with simulated Amazon SNS notification audit logging.
  - AWS Mode:        Amazon DynamoDB (via Boto3 default credential chain / EC2 IAM Role)
                     and Amazon SNS alerts.

Security guarantees:
  - Zero hardcoded AWS access keys or secret keys.
  - Environment variables are used solely for non-secret configuration.
  - Passwords hashed with PBKDF2-SHA256 via Werkzeug.
  - Role-based access control (admin, donor, recipient) on all protected routes/APIs.
"""

from __future__ import annotations

import csv
import io
import json
import logging
import os
import secrets
import tempfile
import threading
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from functools import wraps
from pathlib import Path
from typing import Any

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
from dotenv import load_dotenv
from flask import (
    Flask,
    Response,
    abort,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.exceptions import HTTPException
from werkzeug.security import check_password_hash, generate_password_hash

# ---------------------------------------------------------------------------
# Paths, Environment & Logging
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
INSTANCE_DIR = BASE_DIR / "instance"
DEMO_DATA_FILE = INSTANCE_DIR / "demo_data.json"

load_dotenv(BASE_DIR / ".env")

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("bloodbridge")

# Non-secret AWS & operational configuration
REQUESTED_MODE = os.environ.get("BLOODBRIDGE_MODE", "auto").strip().lower()
AWS_REGION = os.environ.get("AWS_REGION", "us-east-1").strip()
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()

TABLE_CONFIG = {
    "users": os.environ.get("BB_USERS_TABLE", "bloodbridge_users").strip(),
    "donors": os.environ.get("BB_DONORS_TABLE", "bloodbridge_donors").strip(),
    "inventory": os.environ.get("BB_INVENTORY_TABLE", "bloodbridge_inventory").strip(),
    "requests": os.environ.get("BB_REQUESTS_TABLE", "bloodbridge_requests").strip(),
    "donations": os.environ.get("BB_DONATIONS_TABLE", "bloodbridge_donations").strip(),
    "notifications": os.environ.get("BB_NOTIFICATIONS_TABLE", "bloodbridge_notifications").strip(),
    "centers": os.environ.get("BB_CENTERS_TABLE", "bloodbridge_centers").strip(),
}

LOW_STOCK_THRESHOLD = int(os.environ.get("BB_LOW_STOCK_THRESHOLD", "5"))
EXPIRY_WARNING_DAYS = int(os.environ.get("BB_EXPIRY_WARNING_DAYS", "7"))
DONATION_COOLDOWN_DAYS = int(os.environ.get("BB_DONATION_COOLDOWN_DAYS", "56"))

# ---------------------------------------------------------------------------
# Domain Constants & Blood Compatibility Matrix (ABO/Rh)
# ---------------------------------------------------------------------------

BLOOD_GROUPS = ["O-", "O+", "A-", "A+", "B-", "B+", "AB-", "AB+"]
COMPONENTS = ["Whole Blood", "Packed RBC", "Platelets", "Plasma", "Cryoprecipitate"]
COMPONENT_SHELF_LIFE_DAYS = {
    "Whole Blood": 35,
    "Packed RBC": 42,
    "Platelets": 5,
    "Plasma": 365,
    "Cryoprecipitate": 365,
}
URGENCY_LEVELS = ["critical", "urgent", "standard"]
REQUEST_STATUSES = [
    "pending",
    "matching",
    "approved",
    "dispatched",
    "fulfilled",
    "rejected",
    "cancelled",
]
INVENTORY_STATUSES = ["available", "reserved", "dispatched", "expired"]
DONOR_STATUSES = ["available", "cooldown", "unavailable"]

# RBC / Whole Blood compatibility: Recipient -> list of compatible donor blood groups
RBC_COMPATIBLE_DONORS: dict[str, list[str]] = {
    "O-": ["O-"],
    "O+": ["O+", "O-"],
    "A-": ["A-", "O-"],
    "A+": ["A+", "A-", "O+", "O-"],
    "B-": ["B-", "O-"],
    "B+": ["B+", "B-", "O+", "O-"],
    "AB-": ["AB-", "A-", "B-", "O-"],
    "AB+": ["AB+", "AB-", "A+", "A-", "B+", "B-", "O+", "O-"],
}

# Plasma compatibility (inverse of RBC): Recipient -> compatible donor blood groups
PLASMA_COMPATIBLE_DONORS: dict[str, list[str]] = {
    "AB+": ["AB+"],
    "AB-": ["AB-", "AB+"],
    "A+": ["A+", "AB+"],
    "A-": ["A-", "A+", "AB-", "AB+"],
    "B+": ["B+", "AB+"],
    "B-": ["B-", "B+", "AB-", "AB+"],
    "O+": ["O+", "A+", "B+", "AB+"],
    "O-": ["O-", "O+", "A-", "A+", "B-", "B+", "AB-", "AB+"],
}


def compatible_donor_groups(recipient_group: str, component: str = "Packed RBC") -> list[str]:
    """Return ordered list of compatible donor blood groups (exact match first)."""
    if component == "Plasma":
        return list(PLASMA_COMPATIBLE_DONORS.get(recipient_group, [recipient_group]))
    return list(RBC_COMPATIBLE_DONORS.get(recipient_group, [recipient_group]))


def compatible_recipient_groups(donor_group: str) -> list[str]:
    """Return blood groups that can safely receive RBC from donor_group."""
    return [bg for bg, donors in RBC_COMPATIBLE_DONORS.items() if donor_group in donors]


# ---------------------------------------------------------------------------
# Helpers & Serializers
# ---------------------------------------------------------------------------

def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def today_iso() -> str:
    return date.today().isoformat()


def days_offset_iso(days: int) -> str:
    return (date.today() + timedelta(days=days)).isoformat()


def parse_iso_date(value: str | None) -> date | None:
    if not value:
        return None
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def make_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8].upper()}"


def hash_pw(password: str) -> str:
    return generate_password_hash(password, method="pbkdf2:sha256")


def to_dynamo_value(obj: Any) -> Any:
    """Convert floats recursively to Decimal for Boto3 DynamoDB compatibility."""
    if isinstance(obj, bool):
        return obj
    if isinstance(obj, float):
        return Decimal(str(obj))
    if isinstance(obj, dict):
        return {k: to_dynamo_value(v) for k, v in obj.items() if v is not None}
    if isinstance(obj, list):
        return [to_dynamo_value(i) for i in obj]
    return obj


def from_dynamo_value(obj: Any) -> Any:
    """Convert DynamoDB Decimals back to int/float for JSON serialization."""
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    if isinstance(obj, dict):
        return {k: from_dynamo_value(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [from_dynamo_value(i) for i in obj]
    return obj


def public_user(user: dict[str, Any]) -> dict[str, Any]:
    """Strip password hash before returning a user record to the frontend."""
    return {
        "user_id": user.get("user_id"),
        "email": user.get("email"),
        "full_name": user.get("full_name"),
        "role": user.get("role"),
        "phone": user.get("phone", ""),
        "city": user.get("city", ""),
        "organization": user.get("organization", ""),
        "donor_id": user.get("donor_id", ""),
        "created_at": user.get("created_at"),
    }


def sanitize_text(value: Any, max_len: int = 300) -> str:
    return str(value or "").strip()[:max_len]


def is_valid_email(email: str) -> bool:
    return "@" in email and "." in email.split("@")[-1] and len(email) <= 160


# ---------------------------------------------------------------------------
# Realistic Seed Data for BloodBridge Local Demo Mode
# ---------------------------------------------------------------------------

def build_seed_data() -> dict[str, list[dict[str, Any]]]:
    """Create rich, domain-specific BloodBridge demo records with fresh dates."""
    now = utc_now_iso()

    users = [
        {
            "user_id": "USR-ADMIN01",
            "email": "admin@bloodbridge.org",
            "password_hash": hash_pw("Admin@123"),
            "full_name": "Dr. Elena Vance",
            "role": "admin",
            "phone": "+1-555-0100",
            "city": "Boston",
            "organization": "BloodBridge Central Command",
            "donor_id": "",
            "created_at": now,
        },
        {
            "user_id": "USR-DONOR01",
            "email": "donor@bloodbridge.org",
            "password_hash": hash_pw("Donor@123"),
            "full_name": "Marcus Chen",
            "role": "donor",
            "phone": "+1-555-0142",
            "city": "Boston",
            "organization": "Individual Donor",
            "donor_id": "DNR-1001",
            "created_at": now,
        },
        {
            "user_id": "USR-RECIP01",
            "email": "recipient@bloodbridge.org",
            "password_hash": hash_pw("Recipient@123"),
            "full_name": "Priya Nair",
            "role": "recipient",
            "phone": "+1-555-0198",
            "city": "Cambridge",
            "organization": "Mercy General Hospital",
            "donor_id": "",
            "created_at": now,
        },
    ]

    centers = [
        {
            "center_id": "CTR-BOS01",
            "name": "Metro Central Blood Bank",
            "type": "Regional Blood Bank",
            "city": "Boston",
            "address": "420 Commonwealth Ave, Boston, MA 02215",
            "phone": "+1-555-0201",
            "emergency_hotline": "+1-800-555-0111",
            "hours": "24/7 Emergency Operations",
            "email": "dispatch@metrocentralblood.org",
            "capacity_units": 600,
            "created_at": now,
        },
        {
            "center_id": "CTR-CAM02",
            "name": "Mercy General Hospital",
            "type": "Hospital Transfusion Center",
            "city": "Cambridge",
            "address": "115 Mount Auburn St, Cambridge, MA 02138",
            "phone": "+1-555-0202",
            "emergency_hotline": "+1-800-555-0122",
            "hours": "24/7 Trauma & ICU",
            "email": "bloodlab@mercygeneral.org",
            "capacity_units": 320,
            "created_at": now,
        },
        {
            "center_id": "CTR-BRO03",
            "name": "Harborview Medical Center",
            "type": "Hospital Transfusion Center",
            "city": "Brookline",
            "address": "78 Beacon St, Brookline, MA 02445",
            "phone": "+1-555-0203",
            "emergency_hotline": "+1-800-555-0133",
            "hours": "24/7 Emergency Wing",
            "email": "transfusion@harborviewmed.org",
            "capacity_units": 260,
            "created_at": now,
        },
        {
            "center_id": "CTR-SOM04",
            "name": "Northside Community Donor Hub",
            "type": "Collection & Apheresis Center",
            "city": "Somerville",
            "address": "290 Highland Ave, Somerville, MA 02143",
            "phone": "+1-555-0204",
            "emergency_hotline": "+1-800-555-0144",
            "hours": "Mon-Sun 07:00 - 20:00",
            "email": "care@northsidedonors.org",
            "capacity_units": 180,
            "created_at": now,
        },
    ]

    donors = [
        {
            "donor_id": "DNR-1001",
            "user_id": "USR-DONOR01",
            "full_name": "Marcus Chen",
            "email": "donor@bloodbridge.org",
            "phone": "+1-555-0142",
            "blood_group": "O-",
            "age": 29,
            "weight_kg": 72,
            "city": "Boston",
            "address": "48 Newbury St, Boston, MA",
            "last_donation_date": days_offset_iso(-74),
            "eligible_next_date": days_offset_iso(-18),
            "total_donations": 9,
            "availability_status": "available",
            "medical_notes": "Universal donor. Rapid-response volunteer.",
            "created_at": now,
            "updated_at": now,
        },
        {
            "donor_id": "DNR-1002",
            "user_id": "",
            "full_name": "Sofia Rodriguez",
            "email": "sofia.rodriguez@example.org",
            "phone": "+1-555-0155",
            "blood_group": "A+",
            "age": 34,
            "weight_kg": 61,
            "city": "Cambridge",
            "address": "92 Brattle St, Cambridge, MA",
            "last_donation_date": days_offset_iso(-88),
            "eligible_next_date": days_offset_iso(-32),
            "total_donations": 6,
            "availability_status": "available",
            "medical_notes": "Prefers weekend morning appointments.",
            "created_at": now,
            "updated_at": now,
        },
        {
            "donor_id": "DNR-1003",
            "user_id": "",
            "full_name": "David Okafor",
            "email": "david.okafor@example.org",
            "phone": "+1-555-0161",
            "blood_group": "B-",
            "age": 26,
            "weight_kg": 79,
            "city": "Boston",
            "address": "210 Tremont St, Boston, MA",
            "last_donation_date": days_offset_iso(-19),
            "eligible_next_date": days_offset_iso(37),
            "total_donations": 4,
            "availability_status": "cooldown",
            "medical_notes": "Donated Whole Blood 19 days ago.",
            "created_at": now,
            "updated_at": now,
        },
        {
            "donor_id": "DNR-1004",
            "user_id": "",
            "full_name": "Hannah Kim",
            "email": "hannah.kim@example.org",
            "phone": "+1-555-0168",
            "blood_group": "AB+",
            "age": 31,
            "weight_kg": 58,
            "city": "Brookline",
            "address": "165 Harvard St, Brookline, MA",
            "last_donation_date": days_offset_iso(-65),
            "eligible_next_date": days_offset_iso(-9),
            "total_donations": 11,
            "availability_status": "available",
            "medical_notes": "Universal plasma donor; platelet apheresis cleared.",
            "created_at": now,
            "updated_at": now,
        },
        {
            "donor_id": "DNR-1005",
            "user_id": "",
            "full_name": "Liam Patel",
            "email": "liam.patel@example.org",
            "phone": "+1-555-0174",
            "blood_group": "O+",
            "age": 41,
            "weight_kg": 83,
            "city": "Somerville",
            "address": "74 Davis Square, Somerville, MA",
            "last_donation_date": days_offset_iso(-102),
            "eligible_next_date": days_offset_iso(-46),
            "total_donations": 14,
            "availability_status": "available",
            "medical_notes": "No restrictions. Regular community donor.",
            "created_at": now,
            "updated_at": now,
        },
        {
            "donor_id": "DNR-1006",
            "user_id": "",
            "full_name": "Amara Hassan",
            "email": "amara.hassan@example.org",
            "phone": "+1-555-0180",
            "blood_group": "A-",
            "age": 27,
            "weight_kg": 64,
            "city": "Boston",
            "address": "331 Huntington Ave, Boston, MA",
            "last_donation_date": days_offset_iso(-61),
            "eligible_next_date": days_offset_iso(-5),
            "total_donations": 5,
            "availability_status": "available",
            "medical_notes": "Rare Rh-negative donor; SMS/SNS opt-in.",
            "created_at": now,
            "updated_at": now,
        },
        {
            "donor_id": "DNR-1007",
            "user_id": "",
            "full_name": "Noah Bergstrom",
            "email": "noah.bergstrom@example.org",
            "phone": "+1-555-0187",
            "blood_group": "B+",
            "age": 36,
            "weight_kg": 76,
            "city": "Cambridge",
            "address": "18 Kendall Sq, Cambridge, MA",
            "last_donation_date": days_offset_iso(-95),
            "eligible_next_date": days_offset_iso(-39),
            "total_donations": 8,
            "availability_status": "available",
            "medical_notes": "On-call hospital employee donor.",
            "created_at": now,
            "updated_at": now,
        },
        {
            "donor_id": "DNR-1008",
            "user_id": "",
            "full_name": "Claire Beaumont",
            "email": "claire.beaumont@example.org",
            "phone": "+1-555-0192",
            "blood_group": "AB-",
            "age": 33,
            "weight_kg": 62,
            "city": "Brookline",
            "address": "50 Coolidge Corner, Brookline, MA",
            "last_donation_date": days_offset_iso(-120),
            "eligible_next_date": days_offset_iso(-64),
            "total_donations": 7,
            "availability_status": "available",
            "medical_notes": "Rare AB- donor.",
            "created_at": now,
            "updated_at": now,
        },
    ]

    inventory = [
        {
            "unit_id": "UNT-2001",
            "blood_group": "O-",
            "component": "Packed RBC",
            "quantity": 3,
            "volume_ml": 350,
            "donor_id": "DNR-1001",
            "center_name": "Metro Central Blood Bank",
            "city": "Boston",
            "collected_date": days_offset_iso(-12),
            "expiry_date": days_offset_iso(30),
            "status": "available",
            "notes": "Low stock reserve for trauma bay.",
            "updated_at": now,
        },
        {
            "unit_id": "UNT-2002",
            "blood_group": "O+",
            "component": "Whole Blood",
            "quantity": 12,
            "volume_ml": 450,
            "donor_id": "DNR-1005",
            "center_name": "Metro Central Blood Bank",
            "city": "Boston",
            "collected_date": days_offset_iso(-8),
            "expiry_date": days_offset_iso(27),
            "status": "available",
            "notes": "Standard cold-chain vault A2.",
            "updated_at": now,
        },
        {
            "unit_id": "UNT-2003",
            "blood_group": "O+",
            "component": "Platelets",
            "quantity": 4,
            "volume_ml": 250,
            "donor_id": "DNR-1005",
            "center_name": "Mercy General Hospital",
            "city": "Cambridge",
            "collected_date": days_offset_iso(-2),
            "expiry_date": days_offset_iso(3),
            "status": "available",
            "notes": "Expiring soon - prioritize surgical schedule.",
            "updated_at": now,
        },
        {
            "unit_id": "UNT-2004",
            "blood_group": "A+",
            "component": "Packed RBC",
            "quantity": 9,
            "volume_ml": 350,
            "donor_id": "DNR-1002",
            "center_name": "Mercy General Hospital",
            "city": "Cambridge",
            "collected_date": days_offset_iso(-10),
            "expiry_date": days_offset_iso(32),
            "status": "available",
            "notes": "Screened & cross-match ready.",
            "updated_at": now,
        },
        {
            "unit_id": "UNT-2005",
            "blood_group": "A+",
            "component": "Plasma",
            "quantity": 6,
            "volume_ml": 300,
            "donor_id": "DNR-1002",
            "center_name": "Northside Community Donor Hub",
            "city": "Somerville",
            "collected_date": days_offset_iso(-22),
            "expiry_date": days_offset_iso(343),
            "status": "available",
            "notes": "Fresh frozen plasma (-30C).",
            "updated_at": now,
        },
        {
            "unit_id": "UNT-2006",
            "blood_group": "A-",
            "component": "Packed RBC",
            "quantity": 4,
            "volume_ml": 350,
            "donor_id": "DNR-1006",
            "center_name": "Metro Central Blood Bank",
            "city": "Boston",
            "collected_date": days_offset_iso(-36),
            "expiry_date": days_offset_iso(6),
            "status": "available",
            "notes": "Approaching expiry - notify partner hospitals.",
            "updated_at": now,
        },
        {
            "unit_id": "UNT-2007",
            "blood_group": "B+",
            "component": "Whole Blood",
            "quantity": 10,
            "volume_ml": 450,
            "donor_id": "DNR-1007",
            "center_name": "Harborview Medical Center",
            "city": "Brookline",
            "collected_date": days_offset_iso(-7),
            "expiry_date": days_offset_iso(28),
            "status": "available",
            "notes": "Healthy stock level.",
            "updated_at": now,
        },
        {
            "unit_id": "UNT-2008",
            "blood_group": "B-",
            "component": "Whole Blood",
            "quantity": 2,
            "volume_ml": 450,
            "donor_id": "DNR-1003",
            "center_name": "Metro Central Blood Bank",
            "city": "Boston",
            "collected_date": days_offset_iso(-19),
            "expiry_date": days_offset_iso(16),
            "status": "available",
            "notes": "Critical low stock - recruit B- / O- donors.",
            "updated_at": now,
        },
        {
            "unit_id": "UNT-2009",
            "blood_group": "AB+",
            "component": "Plasma",
            "quantity": 8,
            "volume_ml": 300,
            "donor_id": "DNR-1004",
            "center_name": "Harborview Medical Center",
            "city": "Brookline",
            "collected_date": days_offset_iso(-14),
            "expiry_date": days_offset_iso(351),
            "status": "available",
            "notes": "Universal plasma lot.",
            "updated_at": now,
        },
        {
            "unit_id": "UNT-2010",
            "blood_group": "AB+",
            "component": "Packed RBC",
            "quantity": 5,
            "volume_ml": 350,
            "donor_id": "DNR-1004",
            "center_name": "Northside Community Donor Hub",
            "city": "Somerville",
            "collected_date": days_offset_iso(-15),
            "expiry_date": days_offset_iso(27),
            "status": "available",
            "notes": "Verified vault B1.",
            "updated_at": now,
        },
        {
            "unit_id": "UNT-2011",
            "blood_group": "AB-",
            "component": "Packed RBC",
            "quantity": 3,
            "volume_ml": 350,
            "donor_id": "DNR-1008",
            "center_name": "Mercy General Hospital",
            "city": "Cambridge",
            "collected_date": days_offset_iso(-9),
            "expiry_date": days_offset_iso(33),
            "status": "available",
            "notes": "Rare Rh-negative reserve.",
            "updated_at": now,
        },
        {
            "unit_id": "UNT-2012",
            "blood_group": "O-",
            "component": "Whole Blood",
            "quantity": 2,
            "volume_ml": 450,
            "donor_id": "DNR-1001",
            "center_name": "Harborview Medical Center",
            "city": "Brookline",
            "collected_date": days_offset_iso(-6),
            "expiry_date": days_offset_iso(29),
            "status": "reserved",
            "notes": "Reserved for REQ-3002 surgical standby.",
            "updated_at": now,
        },
        {
            "unit_id": "UNT-2013",
            "blood_group": "A+",
            "component": "Platelets",
            "quantity": 3,
            "volume_ml": 250,
            "donor_id": "DNR-1002",
            "center_name": "Metro Central Blood Bank",
            "city": "Boston",
            "collected_date": days_offset_iso(-1),
            "expiry_date": days_offset_iso(4),
            "status": "available",
            "notes": "Fresh apheresis platelets.",
            "updated_at": now,
        },
        {
            "unit_id": "UNT-2014",
            "blood_group": "B+",
            "component": "Cryoprecipitate",
            "quantity": 4,
            "volume_ml": 150,
            "donor_id": "DNR-1007",
            "center_name": "Metro Central Blood Bank",
            "city": "Boston",
            "collected_date": days_offset_iso(-30),
            "expiry_date": days_offset_iso(335),
            "status": "available",
            "notes": "Coagulation factor reserve.",
            "updated_at": now,
        },
    ]

    requests_list = [
        {
            "request_id": "REQ-3001",
            "recipient_user_id": "USR-RECIP01",
            "patient_name": "E. Morales",
            "hospital_name": "Mercy General Hospital",
            "city": "Cambridge",
            "blood_group": "O-",
            "component": "Packed RBC",
            "units_needed": 3,
            "units_fulfilled": 0,
            "urgency": "critical",
            "contact_phone": "+1-555-0198",
            "required_by": today_iso(),
            "medical_reason": "Emergency trauma surgery — active hemorrhage in OR-4.",
            "status": "pending",
            "assigned_unit_ids": [],
            "pledged_donor_ids": ["DNR-1001"],
            "admin_notes": "Flagged for immediate coordinator review.",
            "created_at": now,
            "updated_at": now,
        },
        {
            "request_id": "REQ-3002",
            "recipient_user_id": "USR-RECIP01",
            "patient_name": "R. Takahashi",
            "hospital_name": "Harborview Medical Center",
            "city": "Brookline",
            "blood_group": "O-",
            "component": "Whole Blood",
            "units_needed": 2,
            "units_fulfilled": 0,
            "urgency": "urgent",
            "contact_phone": "+1-555-0203",
            "required_by": days_offset_iso(1),
            "medical_reason": "Scheduled cardiothoracic bypass standby.",
            "status": "approved",
            "assigned_unit_ids": ["UNT-2012"],
            "pledged_donor_ids": [],
            "admin_notes": "Units UNT-2012 reserved for dispatch.",
            "created_at": now,
            "updated_at": now,
        },
        {
            "request_id": "REQ-3003",
            "recipient_user_id": "USR-RECIP01",
            "patient_name": "M. Al-Mansoor",
            "hospital_name": "Mercy General Hospital",
            "city": "Cambridge",
            "blood_group": "B-",
            "component": "Whole Blood",
            "units_needed": 2,
            "units_fulfilled": 0,
            "urgency": "critical",
            "contact_phone": "+1-555-0198",
            "required_by": today_iso(),
            "medical_reason": "Severe acute anemia requiring urgent transfusion.",
            "status": "pending",
            "assigned_unit_ids": [],
            "pledged_donor_ids": [],
            "admin_notes": "",
            "created_at": now,
            "updated_at": now,
        },
        {
            "request_id": "REQ-3004",
            "recipient_user_id": "USR-RECIP01",
            "patient_name": "K. O'Connor",
            "hospital_name": "Metro Central Blood Bank",
            "city": "Boston",
            "blood_group": "A+",
            "component": "Platelets",
            "units_needed": 2,
            "units_fulfilled": 2,
            "urgency": "urgent",
            "contact_phone": "+1-555-0201",
            "required_by": days_offset_iso(-1),
            "medical_reason": "Oncology platelet support.",
            "status": "dispatched",
            "assigned_unit_ids": [],
            "pledged_donor_ids": [],
            "admin_notes": "Courier dispatched via cold-chain unit #7.",
            "created_at": now,
            "updated_at": now,
        },
        {
            "request_id": "REQ-3005",
            "recipient_user_id": "USR-RECIP01",
            "patient_name": "S. Kowalski",
            "hospital_name": "Harborview Medical Center",
            "city": "Brookline",
            "blood_group": "AB+",
            "component": "Plasma",
            "units_needed": 4,
            "units_fulfilled": 4,
            "urgency": "standard",
            "contact_phone": "+1-555-0203",
            "required_by": days_offset_iso(-3),
            "medical_reason": "Post-operative clotting factor replacement.",
            "status": "fulfilled",
            "assigned_unit_ids": [],
            "pledged_donor_ids": [],
            "admin_notes": "Delivered and confirmed received by ICU.",
            "created_at": now,
            "updated_at": now,
        },
        {
            "request_id": "REQ-3006",
            "recipient_user_id": "USR-RECIP01",
            "patient_name": "T. Nguyen",
            "hospital_name": "Mercy General Hospital",
            "city": "Cambridge",
            "blood_group": "A-",
            "component": "Packed RBC",
            "units_needed": 2,
            "units_fulfilled": 0,
            "urgency": "standard",
            "contact_phone": "+1-555-0198",
            "required_by": days_offset_iso(3),
            "medical_reason": "Pre-surgical orthopedic cross-match request.",
            "status": "pending",
            "assigned_unit_ids": [],
            "pledged_donor_ids": [],
            "admin_notes": "",
            "created_at": now,
            "updated_at": now,
        },
    ]

    donations = [
        {
            "donation_id": "DON-4001",
            "donor_id": "DNR-1001",
            "donor_name": "Marcus Chen",
            "blood_group": "O-",
            "component": "Packed RBC",
            "units_collected": 1,
            "volume_ml": 350,
            "center_name": "Metro Central Blood Bank",
            "donation_date": days_offset_iso(-74),
            "inventory_unit_id": "UNT-2001",
            "notes": "Screening passed. Excellent hemoglobin (15.1 g/dL).",
            "created_at": now,
        },
        {
            "donation_id": "DON-4002",
            "donor_id": "DNR-1001",
            "donor_name": "Marcus Chen",
            "blood_group": "O-",
            "component": "Whole Blood",
            "units_collected": 1,
            "volume_ml": 450,
            "center_name": "Metro Central Blood Bank",
            "donation_date": days_offset_iso(-138),
            "inventory_unit_id": "",
            "notes": "Routine quarterly donation.",
            "created_at": now,
        },
        {
            "donation_id": "DON-4003",
            "donor_id": "DNR-1003",
            "donor_name": "David Okafor",
            "blood_group": "B-",
            "component": "Whole Blood",
            "units_collected": 2,
            "volume_ml": 450,
            "center_name": "Metro Central Blood Bank",
            "donation_date": days_offset_iso(-19),
            "inventory_unit_id": "UNT-2008",
            "notes": "Emergency appeal response.",
            "created_at": now,
        },
        {
            "donation_id": "DON-4004",
            "donor_id": "DNR-1002",
            "donor_name": "Sofia Rodriguez",
            "blood_group": "A+",
            "component": "Packed RBC",
            "units_collected": 2,
            "volume_ml": 350,
            "center_name": "Mercy General Hospital",
            "donation_date": days_offset_iso(-88),
            "inventory_unit_id": "UNT-2004",
            "notes": "Smooth donation, zero adverse events.",
            "created_at": now,
        },
        {
            "donation_id": "DON-4005",
            "donor_id": "DNR-1004",
            "donor_name": "Hannah Kim",
            "blood_group": "AB+",
            "component": "Plasma",
            "units_collected": 2,
            "volume_ml": 300,
            "center_name": "Harborview Medical Center",
            "donation_date": days_offset_iso(-65),
            "inventory_unit_id": "UNT-2009",
            "notes": "Universal plasma collection.",
            "created_at": now,
        },
    ]

    notifications = [
        {
            "notification_id": "NTF-5001",
            "event_type": "EMERGENCY_REQUEST_CREATED",
            "subject": "[CRITICAL] O- Packed RBC Needed at Mercy General Hospital",
            "message": "Request REQ-3001 requires 3 unit(s) of O- Packed RBC by today. Eligible O- donors notified.",
            "blood_group": "O-",
            "target_role": "all",
            "target_user_id": "",
            "channel": "sns_simulated",
            "delivery_status": "simulated",
            "sns_message_id": "sim-msg-5001a9c2",
            "created_at": now,
        },
        {
            "notification_id": "NTF-5002",
            "event_type": "DONOR_PLEDGE_RECEIVED",
            "subject": "Donor Pledge Confirmed for REQ-3001",
            "message": "Marcus Chen (O-, DNR-1001) pledged to support emergency request REQ-3001 at Mercy General Hospital.",
            "blood_group": "O-",
            "target_role": "admin",
            "target_user_id": "USR-RECIP01",
            "channel": "sns_simulated",
            "delivery_status": "simulated",
            "sns_message_id": "sim-msg-5002f4b1",
            "created_at": now,
        },
        {
            "notification_id": "NTF-5003",
            "event_type": "LOW_STOCK_ALERT",
            "subject": "Low Blood Stock Warning: B- (2 units available)",
            "message": "Available stock for B- has dropped to 2 unit(s), below threshold of 5. Consider donor outreach.",
            "blood_group": "B-",
            "target_role": "admin",
            "target_user_id": "",
            "channel": "sns_simulated",
            "delivery_status": "simulated",
            "sns_message_id": "sim-msg-5003d7e9",
            "created_at": now,
        },
        {
            "notification_id": "NTF-5004",
            "event_type": "REQUEST_STATUS_UPDATED",
            "subject": "Request REQ-3002 Approved & Reserved",
            "message": "2 unit(s) of O- Whole Blood (UNT-2012) have been reserved for Harborview Medical Center.",
            "blood_group": "O-",
            "target_role": "recipient",
            "target_user_id": "USR-RECIP01",
            "channel": "sns_simulated",
            "delivery_status": "simulated",
            "sns_message_id": "sim-msg-5004b2a7",
            "created_at": now,
        },
        {
            "notification_id": "NTF-5005",
            "event_type": "LOW_STOCK_ALERT",
            "subject": "Low Blood Stock Warning: O- (3 units available)",
            "message": "Available stock for O- (universal RBC donor) is at 3 unit(s), below threshold of 5.",
            "blood_group": "O-",
            "target_role": "admin",
            "target_user_id": "",
            "channel": "sns_simulated",
            "delivery_status": "simulated",
            "sns_message_id": "sim-msg-5005e1c3",
            "created_at": now,
        },
    ]

    return {
        "users": users,
        "centers": centers,
        "donors": donors,
        "inventory": inventory,
        "requests": requests_list,
        "donations": donations,
        "notifications": notifications,
    }


# ---------------------------------------------------------------------------
# Persistence Layer: Local JSON Store & Amazon DynamoDB Store
# ---------------------------------------------------------------------------

COLLECTION_KEYS = {
    "users": ("user_id", None),
    "donors": ("donor_id", None),
    "inventory": ("unit_id", None),
    "requests": ("request_id", None),
    "donations": ("donor_id", "donation_id"),
    "notifications": ("notification_id", "created_at"),
    "centers": ("center_id", None),
}


class LocalJSONStore:
    """Thread-safe persistent JSON datastore stored inside instance/demo_data.json."""

    mode = "demo"

    def __init__(self, file_path: Path) -> None:
        self.file_path = file_path
        self._lock = threading.RLock()
        self.file_path.parent.mkdir(parents=True, exist_ok=True)
        with self._lock:
            if not self.file_path.exists():
                self._write_unlocked(build_seed_data())
                logger.info("Seeded local demo database at %s", self.file_path)
            else:
                # Ensure all expected collections exist
                data = self._read_unlocked()
                changed = False
                for col in COLLECTION_KEYS:
                    if col not in data or not isinstance(data[col], list):
                        data[col] = []
                        changed = True
                if changed:
                    self._write_unlocked(data)

    def _read_unlocked(self) -> dict[str, list[dict[str, Any]]]:
        try:
            with self.file_path.open("r", encoding="utf-8") as fh:
                payload = json.load(fh)
            if not isinstance(payload, dict):
                raise ValueError("Invalid JSON datastore format")
            return payload
        except (OSError, ValueError, json.JSONDecodeError) as exc:
            logger.warning("Local demo DB unreadable (%s); re-seeding.", exc)
            seed = build_seed_data()
            self._write_unlocked(seed)
            return seed

    def _write_unlocked(self, data: dict[str, list[dict[str, Any]]]) -> None:
        fd, tmp_name = tempfile.mkstemp(
            dir=str(self.file_path.parent), prefix=".demo_data_", suffix=".tmp"
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as tmp_fh:
                json.dump(data, tmp_fh, indent=2, ensure_ascii=False)
                tmp_fh.flush()
                os.fsync(tmp_fh.fileno())
            os.replace(tmp_name, self.file_path)
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise

    def list_all(self, collection: str) -> list[dict[str, Any]]:
        with self._lock:
            data = self._read_unlocked()
            return [dict(item) for item in data.get(collection, [])]

    def get_by_id(self, collection: str, item_id: str) -> dict[str, Any] | None:
        pk, sk = COLLECTION_KEYS[collection]
        lookup_field = sk if collection == "donations" else pk
        with self._lock:
            for item in self._read_unlocked().get(collection, []):
                if str(item.get(lookup_field)) == str(item_id):
                    return dict(item)
        return None

    def find_user_by_email(self, email: str) -> dict[str, Any] | None:
        target = email.strip().lower()
        with self._lock:
            for user in self._read_unlocked().get("users", []):
                if str(user.get("email", "")).strip().lower() == target:
                    return dict(user)
        return None

    def list_donations_for_donor(self, donor_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = [
                dict(d)
                for d in self._read_unlocked().get("donations", [])
                if d.get("donor_id") == donor_id
            ]
        return sorted(rows, key=lambda x: x.get("donation_date", ""), reverse=True)

    def put_item(self, collection: str, item: dict[str, Any]) -> dict[str, Any]:
        pk, sk = COLLECTION_KEYS[collection]
        with self._lock:
            data = self._read_unlocked()
            rows = data.setdefault(collection, [])
            replaced = False
            for idx, existing in enumerate(rows):
                match_pk = str(existing.get(pk)) == str(item.get(pk))
                match_sk = True if not sk else str(existing.get(sk)) == str(item.get(sk))
                if match_pk and match_sk:
                    rows[idx] = dict(item)
                    replaced = True
                    break
            if not replaced:
                rows.append(dict(item))
            self._write_unlocked(data)
        return dict(item)

    def delete_item(self, collection: str, item_id: str, sort_key_val: str | None = None) -> bool:
        pk, sk = COLLECTION_KEYS[collection]
        with self._lock:
            data = self._read_unlocked()
            rows = data.get(collection, [])
            before = len(rows)
            if sk and sort_key_val is not None:
                rows = [
                    r for r in rows
                    if not (str(r.get(pk)) == str(item_id) and str(r.get(sk)) == str(sort_key_val))
                ]
            else:
                lookup_field = sk if collection == "donations" else pk
                rows = [r for r in rows if str(r.get(lookup_field)) != str(item_id)]
            data[collection] = rows
            if len(rows) < before:
                self._write_unlocked(data)
                return True
            return False


class DynamoDBStore:
    """Amazon DynamoDB backend using Boto3 default credential provider chain (IAM Role on EC2)."""

    mode = "aws"

    def __init__(self, region: str, table_map: dict[str, str]) -> None:
        self.region = region
        self.table_map = table_map
        boto_cfg = BotoConfig(
            region_name=region,
            connect_timeout=4,
            read_timeout=6,
            retries={"max_attempts": 2, "mode": "standard"},
        )
        self._resource = boto3.resource("dynamodb", config=boto_cfg)
        self._tables = {key: self._resource.Table(name) for key, name in table_map.items()}

    def verify_connectivity(self) -> None:
        """Verify IAM credentials and DynamoDB table accessibility via DescribeTable."""
        self._tables["users"].load()

    def list_all(self, collection: str) -> list[dict[str, Any]]:
        table = self._tables[collection]
        items: list[dict[str, Any]] = []
        resp = table.scan()
        items.extend(resp.get("Items", []))
        while "LastEvaluatedKey" in resp:
            resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
            items.extend(resp.get("Items", []))
        return [from_dynamo_value(i) for i in items]

    def get_by_id(self, collection: str, item_id: str) -> dict[str, Any] | None:
        pk, sk = COLLECTION_KEYS[collection]
        if sk:
            # Scan fallback when only one key is known (e.g. donation_id or notification_id)
            key_attr = sk if collection == "donations" else pk
            items = self.list_all(collection)
            for row in items:
                if str(row.get(key_attr)) == str(item_id):
                    return row
            return None
        resp = self._tables[collection].get_item(Key={pk: item_id})
        item = resp.get("Item")
        return from_dynamo_value(item) if item else None

    def find_user_by_email(self, email: str) -> dict[str, Any] | None:
        target = email.strip().lower()
        try:
            resp = self._tables["users"].query(
                IndexName="email-index",
                KeyConditionExpression="email = :em",
                ExpressionAttributeValues={":em": target},
                Limit=1,
            )
            items = resp.get("Items", [])
            if items:
                return from_dynamo_value(items[0])
            return None
        except ClientError:
            # Graceful fallback if optional GSI is not yet created
            for u in self.list_all("users"):
                if str(u.get("email", "")).strip().lower() == target:
                    return u
            return None

    def list_donations_for_donor(self, donor_id: str) -> list[dict[str, Any]]:
        resp = self._tables["donations"].query(
            KeyConditionExpression="donor_id = :d",
            ExpressionAttributeValues={":d": donor_id},
        )
        rows = [from_dynamo_value(i) for i in resp.get("Items", [])]
        return sorted(rows, key=lambda x: x.get("donation_date", ""), reverse=True)

    def put_item(self, collection: str, item: dict[str, Any]) -> dict[str, Any]:
        clean = to_dynamo_value(item)
        self._tables[collection].put_item(Item=clean)
        return dict(item)

    def delete_item(self, collection: str, item_id: str, sort_key_val: str | None = None) -> bool:
        pk, sk = COLLECTION_KEYS[collection]
        existing = self.get_by_id(collection, item_id)
        if not existing:
            return False
        if sk:
            key = {pk: existing[pk], sk: sort_key_val or existing[sk]}
        else:
            key = {pk: item_id}
        self._tables[collection].delete_item(Key=key)
        return True


def init_store() -> tuple[LocalJSONStore | DynamoDBStore, str]:
    """Initialize persistence backend cleanly based on BLOODBRIDGE_MODE."""
    if REQUESTED_MODE == "demo":
        logger.info("BLOODBRIDGE_MODE=demo -> using local JSON store (%s)", DEMO_DATA_FILE)
        return LocalJSONStore(DEMO_DATA_FILE), "Explicitly configured for Local Demo Mode (BLOODBRIDGE_MODE=demo)."

    if REQUESTED_MODE == "aws":
        ddb = DynamoDBStore(AWS_REGION, TABLE_CONFIG)
        ddb.verify_connectivity()
        logger.info("BLOODBRIDGE_MODE=aws -> connected to DynamoDB in %s", AWS_REGION)
        return ddb, f"Connected to Amazon DynamoDB in {AWS_REGION} via IAM credential chain."

    # Auto mode: attempt DynamoDB briefly, fallback cleanly to local demo mode
    try:
        ddb = DynamoDBStore(AWS_REGION, TABLE_CONFIG)
        ddb.verify_connectivity()
        logger.info("Auto mode detected active AWS DynamoDB tables in %s.", AWS_REGION)
        return ddb, f"Auto-detected Amazon DynamoDB in {AWS_REGION} via default IAM credential chain."
    except (NoCredentialsError, ClientError, BotoCoreError, Exception) as exc:
        reason = f"AWS DynamoDB unavailable ({type(exc).__name__}); running in persistent Local Demo Mode."
        logger.info(reason)
        return LocalJSONStore(DEMO_DATA_FILE), reason


# ---------------------------------------------------------------------------
# Notification Service (Amazon SNS + Local Simulation Audit Log)
# ---------------------------------------------------------------------------

class NotificationService:
    """Publishes real alerts via Amazon SNS in AWS mode, or simulates locally in Demo mode."""

    def __init__(self, active_store: LocalJSONStore | DynamoDBStore, region: str, topic_arn: str) -> None:
        self.store = active_store
        self.region = region
        self.topic_arn = topic_arn
        self._sns_client = None
        if self.store.mode == "aws" and self.topic_arn:
            boto_cfg = BotoConfig(
                region_name=region,
                connect_timeout=4,
                read_timeout=6,
                retries={"max_attempts": 2, "mode": "standard"},
            )
            self._sns_client = boto3.client("sns", config=boto_cfg)

    def send(
        self,
        event_type: str,
        subject: str,
        message: str,
        blood_group: str = "",
        target_role: str = "all",
        target_user_id: str = "",
    ) -> dict[str, Any]:
        notif_id = make_id("NTF")
        created_at = utc_now_iso()
        safe_subject = subject[:100]
        delivery_status = "simulated"
        channel = "sns_simulated"
        sns_message_id = f"sim-msg-{uuid.uuid4().hex[:10]}"
        error_detail = ""

        if self._sns_client and self.topic_arn:
            try:
                attrs = {
                    "event_type": {"DataType": "String", "StringValue": event_type},
                }
                if blood_group:
                    attrs["blood_group"] = {"DataType": "String", "StringValue": blood_group}
                resp = self._sns_client.publish(
                    TopicArn=self.topic_arn,
                    Subject=safe_subject,
                    Message=message,
                    MessageAttributes=attrs,
                )
                sns_message_id = resp.get("MessageId", "")
                delivery_status = "published"
                channel = "aws_sns"
                logger.info("SNS published [%s] id=%s", event_type, sns_message_id)
            except (NoCredentialsError, ClientError, BotoCoreError) as exc:
                delivery_status = "failed"
                channel = "aws_sns"
                error_detail = str(exc)[:240]
                sns_message_id = ""
                logger.error("SNS publish failed for [%s]: %s", event_type, error_detail)
        else:
            logger.info("SNS SIMULATED [%s] %s | %s", event_type, safe_subject, message)

        record = {
            "notification_id": notif_id,
            "event_type": event_type,
            "subject": safe_subject,
            "message": message,
            "blood_group": blood_group,
            "target_role": target_role,
            "target_user_id": target_user_id,
            "channel": channel,
            "delivery_status": delivery_status,
            "sns_message_id": sns_message_id,
            "error_detail": error_detail,
            "created_at": created_at,
        }
        self.store.put_item("notifications", record)
        return record


# ---------------------------------------------------------------------------
# Flask App Initialization
# ---------------------------------------------------------------------------

app = Flask(__name__, template_folder="templates", static_folder="static")

_configured_secret = os.environ.get("FLASK_SECRET_KEY", "").strip()
if not _configured_secret or _configured_secret == "replace-with-a-long-random-secret-in-production":
    # Ephemeral strong secret for local runs when env var isn't supplied
    _configured_secret = secrets.token_hex(32)

app.config.update(
    SECRET_KEY=_configured_secret,
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    SESSION_COOKIE_SECURE=os.environ.get("SESSION_COOKIE_SECURE", "0") == "1",
    PERMANENT_SESSION_LIFETIME=timedelta(hours=12),
    JSON_SORT_KEYS=False,
)

store, STORE_STATUS_REASON = init_store()
notifier = NotificationService(store, AWS_REGION, SNS_TOPIC_ARN)


# ---------------------------------------------------------------------------
# Domain Analytics & Helper Logic
# ---------------------------------------------------------------------------

def refresh_inventory_expiry_flags(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Compute live expiry status (days_to_expiry, is_expiring_soon, is_expired)."""
    today = date.today()
    enriched = []
    for raw in items:
        item = dict(raw)
        exp_date = parse_iso_date(item.get("expiry_date"))
        if exp_date:
            delta = (exp_date - today).days
            item["days_to_expiry"] = delta
            item["is_expired"] = delta < 0
            item["is_expiring_soon"] = 0 <= delta <= EXPIRY_WARNING_DAYS
            if delta < 0 and item.get("status") == "available":
                item["effective_status"] = "expired"
            else:
                item["effective_status"] = item.get("status", "available")
        else:
            item["days_to_expiry"] = None
            item["is_expired"] = False
            item["is_expiring_soon"] = False
            item["effective_status"] = item.get("status", "available")
        enriched.append(item)
    return enriched


def compute_donor_eligibility(donor: dict[str, Any]) -> dict[str, Any]:
    """Attach computed cooldown / eligibility countdown fields."""
    row = dict(donor)
    last_dt = parse_iso_date(row.get("last_donation_date"))
    today = date.today()
    if last_dt:
        eligible_dt = last_dt + timedelta(days=DONATION_COOLDOWN_DAYS)
        days_remaining = max(0, (eligible_dt - today).days)
        row["eligible_next_date"] = eligible_dt.isoformat()
        row["days_until_eligible"] = days_remaining
        row["is_eligible_by_date"] = days_remaining == 0
    else:
        row["eligible_next_date"] = today.isoformat()
        row["days_until_eligible"] = 0
        row["is_eligible_by_date"] = True
    return row


def compute_stock_matrix(inventory_items: list[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    """Summarize available, reserved, expiring-soon units for all 8 ABO/Rh blood groups."""
    items = refresh_inventory_expiry_flags(
        inventory_items if inventory_items is not None else store.list_all("inventory")
    )
    matrix = {
        bg: {
            "blood_group": bg,
            "available_units": 0,
            "reserved_units": 0,
            "expiring_soon_units": 0,
            "low_stock": False,
            "status_label": "Healthy",
        }
        for bg in BLOOD_GROUPS
    }
    for item in items:
        bg = item.get("blood_group")
        if bg not in matrix:
            continue
        qty = int(item.get("quantity", 0) or 0)
        eff_status = item.get("effective_status")
        if eff_status == "available":
            matrix[bg]["available_units"] += qty
            if item.get("is_expiring_soon"):
                matrix[bg]["expiring_soon_units"] += qty
        elif eff_status == "reserved":
            matrix[bg]["reserved_units"] += qty

    result = []
    for bg in BLOOD_GROUPS:
        entry = matrix[bg]
        avail = entry["available_units"]
        entry["low_stock"] = avail <= LOW_STOCK_THRESHOLD
        if avail == 0:
            entry["status_label"] = "Out of Stock"
        elif avail <= 2:
            entry["status_label"] = "Critical"
        elif avail <= LOW_STOCK_THRESHOLD:
            entry["status_label"] = "Low Stock"
        else:
            entry["status_label"] = "Healthy"
        result.append(entry)
    return result


def check_and_notify_low_stock(blood_group: str) -> None:
    """Emit a LOW_STOCK_ALERT SNS notification when a blood group drops at/below threshold."""
    if blood_group not in BLOOD_GROUPS:
        return
    matrix = {row["blood_group"]: row for row in compute_stock_matrix()}
    info = matrix.get(blood_group)
    if info and info["available_units"] <= LOW_STOCK_THRESHOLD:
        notifier.send(
            event_type="LOW_STOCK_ALERT",
            subject=f"Low Blood Stock Warning: {blood_group} ({info['available_units']} units available)",
            message=(
                f"Available {blood_group} inventory is now {info['available_units']} unit(s), "
                f"at or below the configured safety threshold of {LOW_STOCK_THRESHOLD}. "
                f"Please coordinate donor outreach or inter-center transfer."
            ),
            blood_group=blood_group,
            target_role="admin",
        )


def match_request_resources(req: dict[str, Any]) -> dict[str, Any]:
    """Match a blood request against available inventory (FEFO) and eligible donors."""
    target_bg = req.get("blood_group", "")
    target_comp = req.get("component", "Packed RBC")
    compat_groups = compatible_donor_groups(target_bg, target_comp)

    all_inv = refresh_inventory_expiry_flags(store.list_all("inventory"))
    matched_units = []
    for item in all_inv:
        if item.get("effective_status") != "available":
            continue
        if item.get("blood_group") not in compat_groups:
            continue
        if int(item.get("quantity", 0) or 0) <= 0:
            continue
        # Match component exactly OR allow Whole Blood for Packed RBC requests as fallback note
        exact_component = item.get("component") == target_comp
        if not exact_component and not (target_comp == "Packed RBC" and item.get("component") == "Whole Blood"):
            continue
        match_type = "exact" if item.get("blood_group") == target_bg and exact_component else "compatible"
        unit_copy = dict(item)
        unit_copy["match_type"] = match_type
        matched_units.append(unit_copy)

    # Sort exact first, then FEFO (earliest expiry date first)
    matched_units.sort(
        key=lambda x: (
            0 if x["match_type"] == "exact" else 1,
            x.get("expiry_date") or "9999-12-31",
        )
    )

    # Compatible eligible donors
    all_donors = [compute_donor_eligibility(d) for d in store.list_all("donors")]
    matched_donors = []
    for d in all_donors:
        if d.get("blood_group") not in compat_groups:
            continue
        if d.get("availability_status") != "available" or not d.get("is_eligible_by_date"):
            continue
        donor_copy = dict(d)
        donor_copy["match_type"] = "exact" if d.get("blood_group") == target_bg else "compatible"
        donor_copy["has_pledged"] = d.get("donor_id") in (req.get("pledged_donor_ids") or [])
        matched_donors.append(donor_copy)

    matched_donors.sort(
        key=lambda x: (
            0 if x["has_pledged"] else 1,
            0 if x["match_type"] == "exact" else 1,
            -int(x.get("total_donations", 0) or 0),
        )
    )

    return {
        "request_id": req.get("request_id"),
        "blood_group": target_bg,
        "component": target_comp,
        "compatible_groups": compat_groups,
        "inventory_matches": matched_units,
        "donor_matches": matched_donors,
        "total_matching_units": sum(int(u.get("quantity", 0)) for u in matched_units),
    }


def sort_requests(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    urgency_rank = {"critical": 0, "urgent": 1, "standard": 2}
    status_rank = {
        "pending": 0,
        "matching": 1,
        "approved": 2,
        "dispatched": 3,
        "fulfilled": 4,
        "rejected": 5,
        "cancelled": 6,
    }
    return sorted(
        rows,
        key=lambda r: (
            status_rank.get(r.get("status", "pending"), 9),
            urgency_rank.get(r.get("urgency", "standard"), 9),
            r.get("required_by") or "9999-12-31",
            r.get("created_at") or "",
        ),
    )


# ---------------------------------------------------------------------------
# Auth Helpers & Decorators
# ---------------------------------------------------------------------------

def get_current_user() -> dict[str, Any] | None:
    uid = session.get("user_id")
    if not uid:
        return None
    return store.get_by_id("users", uid)


def login_required_page(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if not get_current_user():
            return redirect(url_for("login_page", next=request.path))
        return fn(*args, **kwargs)
    return wrapper


def api_auth_required(roles: tuple[str, ...] | None = None):
    def decorator(fn):
        @wraps(fn)
        def wrapper(*args, **kwargs):
            user = get_current_user()
            if not user:
                return jsonify({"error": "Authentication required. Please sign in."}), 401
            if roles and user.get("role") not in roles:
                return jsonify({"error": "Forbidden: insufficient role permissions for this action."}), 403
            return fn(user, *args, **kwargs)
        return wrapper
    return decorator


@app.context_processor
def inject_template_globals() -> dict[str, Any]:
    user = get_current_user()
    return {
        "current_user": public_user(user) if user else None,
        "app_mode": store.mode,
        "aws_region": AWS_REGION,
        "sns_configured": bool(SNS_TOPIC_ARN and store.mode == "aws"),
        "blood_groups": BLOOD_GROUPS,
        "components": COMPONENTS,
        "low_stock_threshold": LOW_STOCK_THRESHOLD,
        "expiry_warning_days": EXPIRY_WARNING_DAYS,
        "cooldown_days": DONATION_COOLDOWN_DAYS,
    }


# ---------------------------------------------------------------------------
# Error Handlers
# ---------------------------------------------------------------------------

@app.errorhandler(HTTPException)
def handle_http_exception(exc: HTTPException):
    if request.path.startswith("/api/"):
        return jsonify({"error": exc.description or exc.name}), exc.code
    return render_template("login.html", initial_tab="login", error_banner=exc.description), exc.code


@app.errorhandler(ClientError)
def handle_aws_client_error(exc: ClientError):
    code = exc.response.get("Error", {}).get("Code", "AWSClientError")
    msg = exc.response.get("Error", {}).get("Message", "An AWS service error occurred.")
    logger.error("AWS ClientError [%s]: %s", code, msg)
    if code in ("AccessDenied", "AccessDeniedException", "UnauthorizedOperation"):
        return jsonify({
            "error": "AWS IAM permission denied. Verify the EC2 instance profile IAM policy.",
            "code": code,
        }), 403
    return jsonify({"error": f"AWS service error ({code}): {msg}", "code": code}), 502


@app.errorhandler(Exception)
def handle_unexpected_error(exc: Exception):
    logger.exception("Unhandled error on %s %s", request.method, request.path)
    if request.path.startswith("/api/"):
        return jsonify({"error": "An unexpected server error occurred. Please check server logs."}), 500
    abort(500)


# ---------------------------------------------------------------------------
# HTML Page Routes
# ---------------------------------------------------------------------------

@app.route("/")
def index_page():
    return render_template("index.html", active_page="home")


@app.route("/login")
def login_page():
    if get_current_user():
        return redirect(url_for("dashboard_page"))
    return render_template("login.html", active_page="login", initial_tab="login")


@app.route("/register")
def register_page():
    if get_current_user():
        return redirect(url_for("dashboard_page"))
    return render_template("login.html", active_page="register", initial_tab="register")


@app.route("/logout")
def logout_redirect():
    session.clear()
    return redirect(url_for("index_page"))


@app.route("/dashboard")
@login_required_page
def dashboard_page():
    return render_template("dashboard.html", active_page="dashboard")


@app.route("/inventory")
@login_required_page
def inventory_page():
    return render_template("inventory.html", active_page="inventory")


@app.route("/donors")
@login_required_page
def donors_page():
    return render_template("donors.html", active_page="donors")


@app.route("/requests")
@login_required_page
def requests_page():
    return render_template("requests.html", active_page="requests")


@app.route("/centers")
@login_required_page
def centers_page():
    return render_template("centers.html", active_page="centers")


@app.route("/notifications")
@login_required_page
def notifications_page():
    return render_template("notifications.html", active_page="notifications")


# ---------------------------------------------------------------------------
# API: System Status & Public Summary
# ---------------------------------------------------------------------------

@app.route("/api/status", methods=["GET"])
def api_status():
    """Return non-secret runtime architecture status (AWS vs Local Demo Mode)."""
    return jsonify({
        "service": "BloodBridge",
        "status": "ok",
        "mode": store.mode,
        "requested_mode": REQUESTED_MODE,
        "reason": STORE_STATUS_REASON,
        "aws_region": AWS_REGION,
        "tables": TABLE_CONFIG,
        "sns_configured": bool(SNS_TOPIC_ARN and store.mode == "aws"),
        "sns_topic_arn_set": bool(SNS_TOPIC_ARN),
        "auth_method": "IAM Instance Profile / Boto3 Default Credential Chain" if store.mode == "aws" else "Local Demo JSON Store (No AWS Credentials Used)",
        "thresholds": {
            "low_stock": LOW_STOCK_THRESHOLD,
            "expiry_warning_days": EXPIRY_WARNING_DAYS,
            "donation_cooldown_days": DONATION_COOLDOWN_DAYS,
        },
        "timestamp": utc_now_iso(),
    })


@app.route("/api/public/summary", methods=["GET"])
def api_public_summary():
    """Public live blood availability, urgent appeals (no PII), and partner centers."""
    inventory = refresh_inventory_expiry_flags(store.list_all("inventory"))
    stock_matrix = compute_stock_matrix(inventory)
    all_requests = sort_requests(store.list_all("requests"))
    donors = [compute_donor_eligibility(d) for d in store.list_all("donors")]
    centers = store.list_all("centers")

    urgent_appeals = [
        {
            "request_id": r["request_id"],
            "hospital_name": r["hospital_name"],
            "city": r["city"],
            "blood_group": r["blood_group"],
            "component": r["component"],
            "units_needed": r["units_needed"],
            "urgency": r["urgency"],
            "required_by": r["required_by"],
            "status": r["status"],
            "pledge_count": len(r.get("pledged_donor_ids") or []),
        }
        for r in all_requests
        if r.get("status") in ("pending", "matching") and r.get("urgency") in ("critical", "urgent")
    ][:6]

    total_available = sum(row["available_units"] for row in stock_matrix)
    eligible_donors = sum(
        1 for d in donors if d.get("availability_status") == "available" and d.get("is_eligible_by_date")
    )
    fulfilled_count = sum(1 for r in all_requests if r.get("status") in ("fulfilled", "dispatched"))
    critical_open = sum(
        1 for r in all_requests if r.get("status") in ("pending", "matching") and r.get("urgency") == "critical"
    )

    return jsonify({
        "mode": store.mode,
        "kpis": {
            "total_available_units": total_available,
            "critical_open_requests": critical_open,
            "eligible_donors": eligible_donors,
            "fulfilled_requests": fulfilled_count,
            "partner_centers": len(centers),
            "low_stock_groups": sum(1 for row in stock_matrix if row["low_stock"]),
        },
        "stock_matrix": stock_matrix,
        "urgent_appeals": urgent_appeals,
        "centers": centers[:4],
    })


@app.route("/api/compatibility/<blood_group>", methods=["GET"])
def api_compatibility(blood_group: str):
    bg = blood_group.strip().upper().replace(" ", "+")
    if bg not in BLOOD_GROUPS:
        return jsonify({"error": f"Invalid blood group. Choose from: {', '.join(BLOOD_GROUPS)}"}), 400
    return jsonify({
        "blood_group": bg,
        "can_receive_rbc_from": compatible_donor_groups(bg, "Packed RBC"),
        "can_donate_rbc_to": compatible_recipient_groups(bg),
        "can_receive_plasma_from": compatible_donor_groups(bg, "Plasma"),
    })


# ---------------------------------------------------------------------------
# API: Authentication
# ---------------------------------------------------------------------------

@app.route("/api/auth/register", methods=["POST"])
def api_register():
    payload = request.get_json(silent=True) or {}
    full_name = sanitize_text(payload.get("full_name"), 120)
    email = sanitize_text(payload.get("email"), 160).lower()
    password = str(payload.get("password") or "")
    role = sanitize_text(payload.get("role"), 20).lower() or "donor"
    phone = sanitize_text(payload.get("phone"), 30)
    city = sanitize_text(payload.get("city"), 80)
    organization = sanitize_text(payload.get("organization"), 120)
    blood_group = sanitize_text(payload.get("blood_group"), 5).upper()

    if role not in ("donor", "recipient"):
        return jsonify({"error": "Self-registration is available for Donor or Recipient accounts only."}), 400
    if len(full_name) < 2:
        return jsonify({"error": "Please enter your full name (at least 2 characters)."}), 400
    if not is_valid_email(email):
        return jsonify({"error": "Please enter a valid email address."}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters long."}), 400
    if store.find_user_by_email(email):
        return jsonify({"error": "An account with this email already exists."}), 409

    if role == "donor":
        if blood_group not in BLOOD_GROUPS:
            return jsonify({"error": "Please select a valid blood group for donor registration."}), 400
        try:
            age = int(payload.get("age") or 25)
            weight_kg = float(payload.get("weight_kg") or 65)
        except (TypeError, ValueError):
            return jsonify({"error": "Age and weight must be valid numbers."}), 400
        if age < 18 or age > 65:
            return jsonify({"error": "Eligible donor age must be between 18 and 65 years."}), 400
        if weight_kg < 45:
            return jsonify({"error": "Minimum donor weight requirement is 45 kg."}), 400
    else:
        age = 0
        weight_kg = 0.0

    now = utc_now_iso()
    user_id = make_id("USR")
    donor_id = make_id("DNR") if role == "donor" else ""

    user_record = {
        "user_id": user_id,
        "email": email,
        "password_hash": hash_pw(password),
        "full_name": full_name,
        "role": role,
        "phone": phone,
        "city": city or "Boston",
        "organization": organization or ("Individual Donor" if role == "donor" else "Hospital / Patient"),
        "donor_id": donor_id,
        "created_at": now,
    }
    store.put_item("users", user_record)

    if role == "donor":
        donor_record = {
            "donor_id": donor_id,
            "user_id": user_id,
            "full_name": full_name,
            "email": email,
            "phone": phone,
            "blood_group": blood_group,
            "age": age,
            "weight_kg": weight_kg,
            "city": city or "Boston",
            "address": sanitize_text(payload.get("address"), 200),
            "last_donation_date": "",
            "eligible_next_date": today_iso(),
            "total_donations": 0,
            "availability_status": "available",
            "medical_notes": "Registered via BloodBridge portal.",
            "created_at": now,
            "updated_at": now,
        }
        store.put_item("donors", donor_record)
        notifier.send(
            event_type="DONOR_REGISTERED",
            subject=f"Welcome to BloodBridge, {full_name} ({blood_group})",
            message=f"Thank you for registering as a {blood_group} donor in {donor_record['city']}. You will be alerted when compatible emergency requests arise.",
            blood_group=blood_group,
            target_role="donor",
            target_user_id=user_id,
        )

    session.clear()
    session["user_id"] = user_id
    session["role"] = role
    session.permanent = True

    return jsonify({"message": "Account created successfully.", "user": public_user(user_record)}), 201


@app.route("/api/auth/login", methods=["POST"])
def api_login():
    payload = request.get_json(silent=True) or {}
    email = sanitize_text(payload.get("email"), 160).lower()
    password = str(payload.get("password") or "")
    if not email or not password:
        return jsonify({"error": "Email and password are required."}), 400

    user = store.find_user_by_email(email)
    if not user or not check_password_hash(user.get("password_hash", ""), password):
        return jsonify({"error": "Invalid email or password."}), 401

    session.clear()
    session["user_id"] = user["user_id"]
    session["role"] = user["role"]
    session.permanent = True

    return jsonify({"message": "Signed in successfully.", "user": public_user(user)})


@app.route("/api/auth/logout", methods=["POST"])
def api_logout():
    session.clear()
    return jsonify({"message": "Signed out successfully."})


@app.route("/api/auth/me", methods=["GET"])
def api_me():
    user = get_current_user()
    if not user:
        return jsonify({"authenticated": False, "user": None}), 200
    profile = None
    if user.get("role") == "donor" and user.get("donor_id"):
        raw = store.get_by_id("donors", user["donor_id"])
        if raw:
            profile = compute_donor_eligibility(raw)
    return jsonify({"authenticated": True, "user": public_user(user), "donor_profile": profile})


# ---------------------------------------------------------------------------
# API: Role-Aware Dashboard
# ---------------------------------------------------------------------------

@app.route("/api/dashboard", methods=["GET"])
@api_auth_required()
def api_dashboard(user: dict[str, Any]):
    role = user["role"]
    inventory = refresh_inventory_expiry_flags(store.list_all("inventory"))
    stock_matrix = compute_stock_matrix(inventory)
    all_requests = sort_requests(store.list_all("requests"))
    all_donors = [compute_donor_eligibility(d) for d in store.list_all("donors")]
    all_notifs = sorted(
        store.list_all("notifications"), key=lambda n: n.get("created_at", ""), reverse=True
    )
    all_centers = store.list_all("centers")

    total_available = sum(row["available_units"] for row in stock_matrix)
    total_reserved = sum(row["reserved_units"] for row in stock_matrix)
    expiring_soon = sum(
        int(i.get("quantity", 0))
        for i in inventory
        if i.get("effective_status") == "available" and i.get("is_expiring_soon")
    )
    low_stock_groups = [row for row in stock_matrix if row["low_stock"]]

    status_counts = {s: 0 for s in REQUEST_STATUSES}
    urgency_counts = {u: 0 for u in URGENCY_LEVELS}
    for r in all_requests:
        st = r.get("status", "pending")
        urg = r.get("urgency", "standard")
        if st in status_counts:
            status_counts[st] += 1
        if urg in urgency_counts and st in ("pending", "matching", "approved"):
            urgency_counts[urg] += 1

    base_payload: dict[str, Any] = {
        "role": role,
        "mode": store.mode,
        "stock_matrix": stock_matrix,
        "low_stock_groups": low_stock_groups,
        "centers_count": len(all_centers),
        "kpis": {
            "total_available_units": total_available,
            "total_reserved_units": total_reserved,
            "expiring_soon_units": expiring_soon,
            "low_stock_count": len(low_stock_groups),
            "critical_requests": sum(
                1 for r in all_requests if r.get("status") in ("pending", "matching") and r.get("urgency") == "critical"
            ),
            "open_requests": sum(
                1 for r in all_requests if r.get("status") in ("pending", "matching", "approved")
            ),
            "fulfilled_requests": status_counts["fulfilled"] + status_counts["dispatched"],
            "total_donors": len(all_donors),
            "eligible_donors": sum(
                1 for d in all_donors if d.get("availability_status") == "available" and d.get("is_eligible_by_date")
            ),
        },
        "status_counts": status_counts,
        "urgency_counts": urgency_counts,
    }

    if role == "admin":
        all_donations = sorted(
            store.list_all("donations"), key=lambda d: d.get("donation_date", ""), reverse=True
        )
        base_payload["priority_requests"] = [
            r for r in all_requests if r.get("status") in ("pending", "matching", "approved")
        ][:8]
        base_payload["recent_donations"] = all_donations[:6]
        base_payload["recent_notifications"] = all_notifs[:8]
    elif role == "donor":
        donor = store.get_by_id("donors", user.get("donor_id", "")) if user.get("donor_id") else None
        donor_info = compute_donor_eligibility(donor) if donor else None
        donor_bg = donor_info.get("blood_group") if donor_info else ""
        can_donate_to = compatible_recipient_groups(donor_bg) if donor_bg else []
        matching_requests = [
            r for r in all_requests
            if r.get("status") in ("pending", "matching") and r.get("blood_group") in can_donate_to
        ]
        donations = store.list_donations_for_donor(donor_info["donor_id"]) if donor_info else []
        base_payload["donor_profile"] = donor_info
        base_payload["compatible_recipient_groups"] = can_donate_to
        base_payload["matching_requests"] = matching_requests[:8]
        base_payload["recent_donations"] = donations[:6]
        base_payload["recent_notifications"] = [
            n for n in all_notifs
            if n.get("target_role") in ("all", "donor")
            or n.get("target_user_id") == user["user_id"]
            or (donor_bg and n.get("blood_group") == donor_bg)
        ][:8]
    else:
        # recipient
        my_requests = [r for r in all_requests if r.get("recipient_user_id") == user["user_id"]]
        base_payload["my_requests"] = my_requests[:10]
        base_payload["my_kpis"] = {
            "active": sum(1 for r in my_requests if r.get("status") in ("pending", "matching", "approved")),
            "dispatched": sum(1 for r in my_requests if r.get("status") == "dispatched"),
            "fulfilled": sum(1 for r in my_requests if r.get("status") == "fulfilled"),
            "total": len(my_requests),
        }
        base_payload["recent_notifications"] = [
            n for n in all_notifs
            if n.get("target_role") in ("all", "recipient") or n.get("target_user_id") == user["user_id"]
        ][:8]

    return jsonify(base_payload)


# ---------------------------------------------------------------------------
# API: Blood Inventory Management
# ---------------------------------------------------------------------------

@app.route("/api/inventory", methods=["GET"])
@api_auth_required()
def api_list_inventory(user: dict[str, Any]):
    rows = refresh_inventory_expiry_flags(store.list_all("inventory"))
    bg = sanitize_text(request.args.get("blood_group"), 5).upper()
    comp = sanitize_text(request.args.get("component"), 40)
    status = sanitize_text(request.args.get("status"), 20).lower()
    city = sanitize_text(request.args.get("city"), 80).lower()
    expiring_only = request.args.get("expiring_soon", "").lower() in ("1", "true", "yes")
    query = sanitize_text(request.args.get("q"), 100).lower()

    filtered = []
    for item in rows:
        if bg and item.get("blood_group") != bg:
            continue
        if comp and item.get("component") != comp:
            continue
        if status and item.get("effective_status") != status:
            continue
        if city and city not in str(item.get("city", "")).lower():
            continue
        if expiring_only and not item.get("is_expiring_soon"):
            continue
        if query:
            haystack = " ".join([
                str(item.get("unit_id", "")),
                str(item.get("blood_group", "")),
                str(item.get("component", "")),
                str(item.get("center_name", "")),
                str(item.get("city", "")),
                str(item.get("notes", "")),
            ]).lower()
            if query not in haystack:
                continue
        filtered.append(item)

    filtered.sort(key=lambda x: (x.get("expiry_date") or "9999-12-31", x.get("unit_id", "")))
    return jsonify({
        "items": filtered,
        "count": len(filtered),
        "stock_matrix": compute_stock_matrix(rows),
    })


@app.route("/api/inventory/<unit_id>", methods=["GET"])
@api_auth_required()
def api_get_inventory(user: dict[str, Any], unit_id: str):
    item = store.get_by_id("inventory", unit_id)
    if not item:
        return jsonify({"error": f"Inventory lot '{unit_id}' not found."}), 404
    return jsonify(refresh_inventory_expiry_flags([item])[0])


@app.route("/api/inventory", methods=["POST"])
@api_auth_required(roles=("admin",))
def api_create_inventory(user: dict[str, Any]):
    payload = request.get_json(silent=True) or {}
    bg = sanitize_text(payload.get("blood_group"), 5).upper()
    comp = sanitize_text(payload.get("component"), 40)
    center_name = sanitize_text(payload.get("center_name"), 140)
    city = sanitize_text(payload.get("city"), 80)
    collected_date = sanitize_text(payload.get("collected_date"), 20) or today_iso()
    shelf_days = COMPONENT_SHELF_LIFE_DAYS.get(comp, 35)
    collected_dt = parse_iso_date(collected_date)
    if not collected_dt:
        return jsonify({"error": "Invalid collected_date format (expected YYYY-MM-DD)."}), 400
    expiry_date = sanitize_text(payload.get("expiry_date"), 20) or (
        collected_dt + timedelta(days=shelf_days)
    ).isoformat()
    if not parse_iso_date(expiry_date):
        return jsonify({"error": "Invalid expiry_date format (expected YYYY-MM-DD)."}), 400
    status = sanitize_text(payload.get("status"), 20).lower() or "available"

    if bg not in BLOOD_GROUPS:
        return jsonify({"error": "Invalid blood group."}), 400
    if comp not in COMPONENTS:
        return jsonify({"error": "Invalid blood component."}), 400
    if status not in INVENTORY_STATUSES:
        return jsonify({"error": "Invalid inventory status."}), 400
    if not center_name:
        return jsonify({"error": "Blood bank / hospital center name is required."}), 400

    try:
        quantity = int(payload.get("quantity", 1))
        volume_ml = int(payload.get("volume_ml", 350))
    except (TypeError, ValueError):
        return jsonify({"error": "Quantity and volume_ml must be valid integers."}), 400
    if quantity < 1 or quantity > 500:
        return jsonify({"error": "Quantity must be between 1 and 500 units."}), 400
    if volume_ml < 50 or volume_ml > 1000:
        return jsonify({"error": "Volume per unit must be between 50 mL and 1000 mL."}), 400

    item = {
        "unit_id": make_id("UNT"),
        "blood_group": bg,
        "component": comp,
        "quantity": quantity,
        "volume_ml": volume_ml,
        "donor_id": sanitize_text(payload.get("donor_id"), 40),
        "center_name": center_name,
        "city": city or "Boston",
        "collected_date": collected_date,
        "expiry_date": expiry_date,
        "status": status,
        "notes": sanitize_text(payload.get("notes"), 300),
        "updated_at": utc_now_iso(),
    }
    store.put_item("inventory", item)
    return jsonify({"message": "Inventory lot added successfully.", "item": refresh_inventory_expiry_flags([item])[0]}), 201


@app.route("/api/inventory/<unit_id>", methods=["PUT"])
@api_auth_required(roles=("admin",))
def api_update_inventory(user: dict[str, Any], unit_id: str):
    existing = store.get_by_id("inventory", unit_id)
    if not existing:
        return jsonify({"error": f"Inventory lot '{unit_id}' not found."}), 404
    payload = request.get_json(silent=True) or {}
    old_bg = existing.get("blood_group", "")

    if "blood_group" in payload:
        bg = sanitize_text(payload["blood_group"], 5).upper()
        if bg not in BLOOD_GROUPS:
            return jsonify({"error": "Invalid blood group."}), 400
        existing["blood_group"] = bg
    if "component" in payload:
        comp = sanitize_text(payload["component"], 40)
        if comp not in COMPONENTS:
            return jsonify({"error": "Invalid blood component."}), 400
        existing["component"] = comp
    if "quantity" in payload:
        try:
            qty = int(payload["quantity"])
        except (TypeError, ValueError):
            return jsonify({"error": "Quantity must be an integer."}), 400
        if qty < 0 or qty > 500:
            return jsonify({"error": "Quantity must be between 0 and 500."}), 400
        existing["quantity"] = qty
    if "volume_ml" in payload:
        try:
            vol = int(payload["volume_ml"])
        except (TypeError, ValueError):
            return jsonify({"error": "Volume must be an integer."}), 400
        if vol < 50 or vol > 1000:
            return jsonify({"error": "Volume must be between 50 mL and 1000 mL."}), 400
        existing["volume_ml"] = vol
    if "status" in payload:
        st = sanitize_text(payload["status"], 20).lower()
        if st not in INVENTORY_STATUSES:
            return jsonify({"error": "Invalid status."}), 400
        existing["status"] = st
    for field, limit in [("center_name", 140), ("city", 80), ("donor_id", 40), ("notes", 300)]:
        if field in payload:
            existing[field] = sanitize_text(payload[field], limit)
    for dt_field in ("collected_date", "expiry_date"):
        if dt_field in payload and payload[dt_field]:
            if not parse_iso_date(payload[dt_field]):
                return jsonify({"error": f"Invalid {dt_field} format (expected YYYY-MM-DD)."}), 400
            existing[dt_field] = sanitize_text(payload[dt_field], 20)

    existing["updated_at"] = utc_now_iso()
    store.put_item("inventory", existing)

    if existing["status"] != "available" or existing["quantity"] == 0:
        check_and_notify_low_stock(existing["blood_group"])
    if old_bg and old_bg != existing["blood_group"]:
        check_and_notify_low_stock(old_bg)

    return jsonify({"message": "Inventory lot updated.", "item": refresh_inventory_expiry_flags([existing])[0]})


@app.route("/api/inventory/<unit_id>", methods=["DELETE"])
@api_auth_required(roles=("admin",))
def api_delete_inventory(user: dict[str, Any], unit_id: str):
    existing = store.get_by_id("inventory", unit_id)
    if not existing:
        return jsonify({"error": f"Inventory lot '{unit_id}' not found."}), 404
    store.delete_item("inventory", unit_id)
    check_and_notify_low_stock(existing.get("blood_group", ""))
    return jsonify({"message": f"Inventory lot {unit_id} deleted."})


@app.route("/api/inventory/export", methods=["GET"])
@api_auth_required(roles=("admin",))
def api_export_inventory_csv(user: dict[str, Any]):
    rows = refresh_inventory_expiry_flags(store.list_all("inventory"))
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow([
        "Unit ID", "Blood Group", "Component", "Quantity", "Volume (mL)",
        "Center Name", "City", "Collected Date", "Expiry Date", "Status", "Notes",
    ])
    for r in rows:
        writer.writerow([
            r.get("unit_id"), r.get("blood_group"), r.get("component"),
            r.get("quantity"), r.get("volume_ml"), r.get("center_name"),
            r.get("city"), r.get("collected_date"), r.get("expiry_date"),
            r.get("effective_status"), r.get("notes"),
        ])
    return Response(
        output.getvalue(),
        mimetype="text/csv",
        headers={"Content-Disposition": f"attachment; filename=bloodbridge_inventory_{today_iso()}.csv"},
    )


# ---------------------------------------------------------------------------
# API: Donors & Donation Recording
# ---------------------------------------------------------------------------

@app.route("/api/donors", methods=["GET"])
@api_auth_required()
def api_list_donors(user: dict[str, Any]):
    all_donors = [compute_donor_eligibility(d) for d in store.list_all("donors")]

    if user["role"] == "donor":
        own = [d for d in all_donors if d.get("donor_id") == user.get("donor_id") or d.get("user_id") == user["user_id"]]
        return jsonify({"items": own, "count": len(own), "scope": "self"})

    if user["role"] == "recipient":
        # Privacy-preserving summary of eligible donors by blood group for hospital coordinators
        summary = {bg: 0 for bg in BLOOD_GROUPS}
        for d in all_donors:
            if d.get("availability_status") == "available" and d.get("is_eligible_by_date"):
                bg = d.get("blood_group")
                if bg in summary:
                    summary[bg] += 1
        return jsonify({
            "items": [],
            "count": sum(summary.values()),
            "eligible_by_group": summary,
            "scope": "summary",
        })

    # Admin view with filters
    bg = sanitize_text(request.args.get("blood_group"), 5).upper()
    status = sanitize_text(request.args.get("status"), 20).lower()
    city = sanitize_text(request.args.get("city"), 80).lower()
    query = sanitize_text(request.args.get("q"), 100).lower()

    filtered = []
    for d in all_donors:
        if bg and d.get("blood_group") != bg:
            continue
        if status and d.get("availability_status") != status:
            continue
        if city and city not in str(d.get("city", "")).lower():
            continue
        if query:
            haystack = f"{d.get('donor_id')} {d.get('full_name')} {d.get('email')} {d.get('city')} {d.get('blood_group')}".lower()
            if query not in haystack:
                continue
        filtered.append(d)

    filtered.sort(key=lambda x: (-int(x.get("total_donations", 0)), x.get("full_name", "")))
    return jsonify({"items": filtered, "count": len(filtered), "scope": "all"})


@app.route("/api/donors/<donor_id>", methods=["GET"])
@api_auth_required()
def api_get_donor(user: dict[str, Any], donor_id: str):
    donor = store.get_by_id("donors", donor_id)
    if not donor:
        return jsonify({"error": f"Donor '{donor_id}' not found."}), 404
    if user["role"] != "admin" and donor.get("donor_id") != user.get("donor_id"):
        return jsonify({"error": "Forbidden: you can only view your own donor profile."}), 403
    return jsonify(compute_donor_eligibility(donor))


@app.route("/api/donors", methods=["POST"])
@api_auth_required(roles=("admin",))
def api_create_donor(user: dict[str, Any]):
    payload = request.get_json(silent=True) or {}
    full_name = sanitize_text(payload.get("full_name"), 120)
    email = sanitize_text(payload.get("email"), 160).lower()
    phone = sanitize_text(payload.get("phone"), 30)
    bg = sanitize_text(payload.get("blood_group"), 5).upper()
    city = sanitize_text(payload.get("city"), 80)
    status = sanitize_text(payload.get("availability_status"), 20).lower() or "available"

    if len(full_name) < 2:
        return jsonify({"error": "Donor full name is required."}), 400
    if not is_valid_email(email):
        return jsonify({"error": "Valid donor email address is required."}), 400
    if bg not in BLOOD_GROUPS:
        return jsonify({"error": "Invalid blood group."}), 400
    if status not in DONOR_STATUSES:
        return jsonify({"error": "Invalid availability status."}), 400
    try:
        age = int(payload.get("age", 28))
        weight_kg = float(payload.get("weight_kg", 68))
    except (TypeError, ValueError):
        return jsonify({"error": "Age and weight must be numeric."}), 400
    if age < 18 or age > 65:
        return jsonify({"error": "Donor age must be between 18 and 65."}), 400
    if weight_kg < 45:
        return jsonify({"error": "Minimum donor weight is 45 kg."}), 400

    last_date = sanitize_text(payload.get("last_donation_date"), 20)
    if last_date and not parse_iso_date(last_date):
        return jsonify({"error": "Invalid last_donation_date (expected YYYY-MM-DD)."}), 400

    now = utc_now_iso()
    donor = {
        "donor_id": make_id("DNR"),
        "user_id": "",
        "full_name": full_name,
        "email": email,
        "phone": phone,
        "blood_group": bg,
        "age": age,
        "weight_kg": weight_kg,
        "city": city or "Boston",
        "address": sanitize_text(payload.get("address"), 200),
        "last_donation_date": last_date,
        "eligible_next_date": today_iso(),
        "total_donations": int(payload.get("total_donations") or 0),
        "availability_status": status,
        "medical_notes": sanitize_text(payload.get("medical_notes"), 300),
        "created_at": now,
        "updated_at": now,
    }
    donor = compute_donor_eligibility(donor)
    store.put_item("donors", donor)

    notifier.send(
        event_type="DONOR_REGISTERED",
        subject=f"New Donor Added: {full_name} ({bg})",
        message=f"Donor {donor['donor_id']} ({bg}) in {donor['city']} has been enrolled in the BloodBridge registry.",
        blood_group=bg,
        target_role="admin",
    )
    return jsonify({"message": "Donor added successfully.", "item": donor}), 201


@app.route("/api/donors/<donor_id>", methods=["PUT"])
@api_auth_required(roles=("admin", "donor"))
def api_update_donor(user: dict[str, Any], donor_id: str):
    existing = store.get_by_id("donors", donor_id)
    if not existing:
        return jsonify({"error": f"Donor '{donor_id}' not found."}), 404
    if user["role"] == "donor" and existing.get("donor_id") != user.get("donor_id"):
        return jsonify({"error": "Forbidden: you can only update your own donor profile."}), 403

    payload = request.get_json(silent=True) or {}
    for field, limit in [("full_name", 120), ("phone", 30), ("city", 80), ("address", 200), ("medical_notes", 300)]:
        if field in payload:
            existing[field] = sanitize_text(payload[field], limit)
    if "availability_status" in payload:
        st = sanitize_text(payload["availability_status"], 20).lower()
        if st not in DONOR_STATUSES:
            return jsonify({"error": "Invalid availability status."}), 400
        existing["availability_status"] = st
    if "weight_kg" in payload:
        try:
            w = float(payload["weight_kg"])
        except (TypeError, ValueError):
            return jsonify({"error": "Weight must be numeric."}), 400
        if w < 45:
            return jsonify({"error": "Weight must be at least 45 kg."}), 400
        existing["weight_kg"] = w
    if user["role"] == "admin":
        if "blood_group" in payload:
            bg = sanitize_text(payload["blood_group"], 5).upper()
            if bg not in BLOOD_GROUPS:
                return jsonify({"error": "Invalid blood group."}), 400
            existing["blood_group"] = bg
        if "age" in payload:
            try:
                age = int(payload["age"])
            except (TypeError, ValueError):
                return jsonify({"error": "Age must be numeric."}), 400
            if age < 18 or age > 65:
                return jsonify({"error": "Age must be between 18 and 65."}), 400
            existing["age"] = age
        if "email" in payload:
            em = sanitize_text(payload["email"], 160).lower()
            if not is_valid_email(em):
                return jsonify({"error": "Invalid email address."}), 400
            existing["email"] = em
        if "last_donation_date" in payload:
            ld = sanitize_text(payload["last_donation_date"], 20)
            if ld and not parse_iso_date(ld):
                return jsonify({"error": "Invalid last_donation_date."}), 400
            existing["last_donation_date"] = ld

    existing["updated_at"] = utc_now_iso()
    enriched = compute_donor_eligibility(existing)
    store.put_item("donors", enriched)
    return jsonify({"message": "Donor profile updated.", "item": enriched})


@app.route("/api/donors/<donor_id>", methods=["DELETE"])
@api_auth_required(roles=("admin",))
def api_delete_donor(user: dict[str, Any], donor_id: str):
    if not store.delete_item("donors", donor_id):
        return jsonify({"error": f"Donor '{donor_id}' not found."}), 404
    return jsonify({"message": f"Donor {donor_id} removed from registry."})


@app.route("/api/donors/<donor_id>/donations", methods=["GET"])
@api_auth_required()
def api_list_donations(user: dict[str, Any], donor_id: str):
    donor = store.get_by_id("donors", donor_id)
    if not donor:
        return jsonify({"error": f"Donor '{donor_id}' not found."}), 404
    if user["role"] != "admin" and donor.get("donor_id") != user.get("donor_id"):
        return jsonify({"error": "Forbidden: cannot view another donor's history."}), 403
    items = store.list_donations_for_donor(donor_id)
    return jsonify({"items": items, "count": len(items)})


@app.route("/api/donors/<donor_id>/donations", methods=["POST"])
@api_auth_required(roles=("admin",))
def api_record_donation(user: dict[str, Any], donor_id: str):
    """Record a completed donation, auto-create inventory lot, update cooldown, notify via SNS."""
    donor = store.get_by_id("donors", donor_id)
    if not donor:
        return jsonify({"error": f"Donor '{donor_id}' not found."}), 404

    payload = request.get_json(silent=True) or {}
    comp = sanitize_text(payload.get("component"), 40) or "Whole Blood"
    center_name = sanitize_text(payload.get("center_name"), 140) or "Metro Central Blood Bank"
    donation_date = sanitize_text(payload.get("donation_date"), 20) or today_iso()
    notes = sanitize_text(payload.get("notes"), 300)

    if comp not in COMPONENTS:
        return jsonify({"error": "Invalid blood component."}), 400
    d_date = parse_iso_date(donation_date)
    if not d_date:
        return jsonify({"error": "Invalid donation_date format (expected YYYY-MM-DD)."}), 400
    try:
        units_collected = int(payload.get("units_collected", 1))
        volume_ml = int(payload.get("volume_ml", 450 if comp == "Whole Blood" else 350))
    except (TypeError, ValueError):
        return jsonify({"error": "units_collected and volume_ml must be integers."}), 400
    if units_collected < 1 or units_collected > 4:
        return jsonify({"error": "Units collected per donation must be between 1 and 4."}), 400

    # Auto-create inventory lot
    shelf_days = COMPONENT_SHELF_LIFE_DAYS.get(comp, 35)
    expiry_date = (d_date + timedelta(days=shelf_days)).isoformat()
    unit_id = make_id("UNT")
    now = utc_now_iso()

    inv_item = {
        "unit_id": unit_id,
        "blood_group": donor["blood_group"],
        "component": comp,
        "quantity": units_collected,
        "volume_ml": volume_ml,
        "donor_id": donor_id,
        "center_name": center_name,
        "city": donor.get("city", "Boston"),
        "collected_date": donation_date,
        "expiry_date": expiry_date,
        "status": "available",
        "notes": notes or f"Collected from donor {donor_id} ({donor['full_name']}).",
        "updated_at": now,
    }
    store.put_item("inventory", inv_item)

    donation_record = {
        "donation_id": make_id("DON"),
        "donor_id": donor_id,
        "donor_name": donor["full_name"],
        "blood_group": donor["blood_group"],
        "component": comp,
        "units_collected": units_collected,
        "volume_ml": volume_ml,
        "center_name": center_name,
        "donation_date": donation_date,
        "inventory_unit_id": unit_id,
        "notes": notes,
        "created_at": now,
    }
    store.put_item("donations", donation_record)

    # Update donor cooldown & lifetime donation counter
    donor["last_donation_date"] = donation_date
    donor["total_donations"] = int(donor.get("total_donations", 0)) + 1
    donor["availability_status"] = "cooldown"
    donor["updated_at"] = now
    donor = compute_donor_eligibility(donor)
    store.put_item("donors", donor)

    notifier.send(
        event_type="DONATION_RECORDED",
        subject=f"Thank You {donor['full_name']} — {donor['blood_group']} Donation Recorded",
        message=(
            f"Donation {donation_record['donation_id']} ({units_collected} unit(s) {donor['blood_group']} {comp}) "
            f"logged at {center_name} and added to inventory as {unit_id}. "
            f"Next eligible date: {donor['eligible_next_date']}."
        ),
        blood_group=donor["blood_group"],
        target_role="donor",
        target_user_id=donor.get("user_id", ""),
    )

    return jsonify({
        "message": f"Donation recorded and added to inventory as {unit_id}.",
        "donation": donation_record,
        "inventory_unit": refresh_inventory_expiry_flags([inv_item])[0],
        "donor": donor,
    }), 201


# ---------------------------------------------------------------------------
# API: Emergency Blood Requests & Fulfillment Workflow
# ---------------------------------------------------------------------------

@app.route("/api/requests", methods=["GET"])
@api_auth_required()
def api_list_requests(user: dict[str, Any]):
    rows = sort_requests(store.list_all("requests"))
    urgency = sanitize_text(request.args.get("urgency"), 20).lower()
    status = sanitize_text(request.args.get("status"), 20).lower()
    bg = sanitize_text(request.args.get("blood_group"), 5).upper()
    query = sanitize_text(request.args.get("q"), 100).lower()

    donor_profile = None
    can_donate_to: list[str] = []
    if user["role"] == "donor" and user.get("donor_id"):
        donor_profile = store.get_by_id("donors", user["donor_id"])
        if donor_profile:
            can_donate_to = compatible_recipient_groups(donor_profile.get("blood_group", ""))

    filtered = []
    for r in rows:
        # Role-based visibility
        if user["role"] == "recipient" and r.get("recipient_user_id") != user["user_id"]:
            continue
        if user["role"] == "donor":
            donor_id = donor_profile.get("donor_id") if donor_profile else ""
            is_pledged = donor_id and donor_id in (r.get("pledged_donor_ids") or [])
            if not is_pledged and (r.get("status") not in ("pending", "matching") or r.get("blood_group") not in can_donate_to):
                continue

        if urgency and r.get("urgency") != urgency:
            continue
        if status and r.get("status") != status:
            continue
        if bg and r.get("blood_group") != bg:
            continue
        if query:
            haystack = " ".join([
                str(r.get("request_id", "")),
                str(r.get("patient_name", "")),
                str(r.get("hospital_name", "")),
                str(r.get("city", "")),
                str(r.get("blood_group", "")),
                str(r.get("medical_reason", "")),
            ]).lower()
            if query not in haystack:
                continue

        row_copy = dict(r)
        if user["role"] == "donor":
            # Mask patient full name slightly for donor privacy
            pname = str(row_copy.get("patient_name", "Patient"))
            row_copy["patient_name"] = pname.split()[0][:1] + ". " + (pname.split()[-1] if len(pname.split()) > 1 else "Patient")
            row_copy["user_has_pledged"] = bool(
                donor_profile and donor_profile["donor_id"] in (r.get("pledged_donor_ids") or [])
            )
        filtered.append(row_copy)

    return jsonify({"items": filtered, "count": len(filtered)})


@app.route("/api/requests/<request_id>", methods=["GET"])
@api_auth_required()
def api_get_request(user: dict[str, Any], request_id: str):
    req = store.get_by_id("requests", request_id)
    if not req:
        return jsonify({"error": f"Request '{request_id}' not found."}), 404
    if user["role"] == "recipient" and req.get("recipient_user_id") != user["user_id"]:
        return jsonify({"error": "Forbidden: you can only view your own requests."}), 403
    return jsonify(req)


@app.route("/api/requests", methods=["POST"])
@api_auth_required(roles=("admin", "recipient"))
def api_create_request(user: dict[str, Any]):
    payload = request.get_json(silent=True) or {}
    patient_name = sanitize_text(payload.get("patient_name"), 120)
    hospital_name = sanitize_text(payload.get("hospital_name"), 140) or user.get("organization", "")
    city = sanitize_text(payload.get("city"), 80) or user.get("city", "Boston")
    bg = sanitize_text(payload.get("blood_group"), 5).upper()
    comp = sanitize_text(payload.get("component"), 40) or "Packed RBC"
    urgency = sanitize_text(payload.get("urgency"), 20).lower() or "urgent"
    contact_phone = sanitize_text(payload.get("contact_phone"), 30) or user.get("phone", "")
    required_by = sanitize_text(payload.get("required_by"), 20) or today_iso()
    medical_reason = sanitize_text(payload.get("medical_reason"), 400)

    if len(patient_name) < 2:
        return jsonify({"error": "Patient name/identifier is required."}), 400
    if not hospital_name:
        return jsonify({"error": "Hospital name is required."}), 400
    if bg not in BLOOD_GROUPS:
        return jsonify({"error": "Invalid blood group."}), 400
    if comp not in COMPONENTS:
        return jsonify({"error": "Invalid blood component."}), 400
    if urgency not in URGENCY_LEVELS:
        return jsonify({"error": "Invalid urgency level."}), 400
    if not parse_iso_date(required_by):
        return jsonify({"error": "Invalid required_by date (expected YYYY-MM-DD)."}), 400
    if not contact_phone:
        return jsonify({"error": "Contact phone number is required for emergency coordination."}), 400

    try:
        units_needed = int(payload.get("units_needed", 1))
    except (TypeError, ValueError):
        return jsonify({"error": "units_needed must be an integer."}), 400
    if units_needed < 1 or units_needed > 20:
        return jsonify({"error": "Units needed must be between 1 and 20."}), 400

    now = utc_now_iso()
    req_record = {
        "request_id": make_id("REQ"),
        "recipient_user_id": user["user_id"],
        "patient_name": patient_name,
        "hospital_name": hospital_name,
        "city": city,
        "blood_group": bg,
        "component": comp,
        "units_needed": units_needed,
        "units_fulfilled": 0,
        "urgency": urgency,
        "contact_phone": contact_phone,
        "required_by": required_by,
        "medical_reason": medical_reason,
        "status": "pending",
        "assigned_unit_ids": [],
        "pledged_donor_ids": [],
        "admin_notes": "",
        "created_at": now,
        "updated_at": now,
    }
    store.put_item("requests", req_record)

    prefix = "[CRITICAL] " if urgency == "critical" else ("[URGENT] " if urgency == "urgent" else "")
    notifier.send(
        event_type="EMERGENCY_REQUEST_CREATED",
        subject=f"{prefix}{bg} {comp} Needed at {hospital_name}",
        message=(
            f"Request {req_record['request_id']} requires {units_needed} unit(s) of {bg} {comp} "
            f"in {city} by {required_by}. Contact: {contact_phone}. "
            f"Reason: {medical_reason or 'Emergency blood requirement'}."
        ),
        blood_group=bg,
        target_role="all",
        target_user_id=user["user_id"],
    )

    return jsonify({"message": "Blood request submitted and alerts dispatched.", "item": req_record}), 201


@app.route("/api/requests/<request_id>", methods=["PUT"])
@api_auth_required(roles=("admin", "recipient"))
def api_update_request(user: dict[str, Any], request_id: str):
    req = store.get_by_id("requests", request_id)
    if not req:
        return jsonify({"error": f"Request '{request_id}' not found."}), 404
    if user["role"] == "recipient":
        if req.get("recipient_user_id") != user["user_id"]:
            return jsonify({"error": "Forbidden: not your request."}), 403
        if req.get("status") != "pending":
            return jsonify({"error": "Only pending requests can be edited by recipients."}), 400

    payload = request.get_json(silent=True) or {}
    for field, limit in [
        ("patient_name", 120), ("hospital_name", 140), ("city", 80),
        ("contact_phone", 30), ("medical_reason", 400),
    ]:
        if field in payload:
            req[field] = sanitize_text(payload[field], limit)
    if user["role"] == "admin" and "admin_notes" in payload:
        req["admin_notes"] = sanitize_text(payload["admin_notes"], 400)
    if "blood_group" in payload:
        bg = sanitize_text(payload["blood_group"], 5).upper()
        if bg not in BLOOD_GROUPS:
            return jsonify({"error": "Invalid blood group."}), 400
        req["blood_group"] = bg
    if "component" in payload:
        comp = sanitize_text(payload["component"], 40)
        if comp not in COMPONENTS:
            return jsonify({"error": "Invalid component."}), 400
        req["component"] = comp
    if "urgency" in payload:
        urg = sanitize_text(payload["urgency"], 20).lower()
        if urg not in URGENCY_LEVELS:
            return jsonify({"error": "Invalid urgency."}), 400
        req["urgency"] = urg
    if "units_needed" in payload:
        try:
            u = int(payload["units_needed"])
        except (TypeError, ValueError):
            return jsonify({"error": "units_needed must be an integer."}), 400
        if u < 1 or u > 20:
            return jsonify({"error": "Units needed must be between 1 and 20."}), 400
        req["units_needed"] = u
    if "required_by" in payload and payload["required_by"]:
        if not parse_iso_date(payload["required_by"]):
            return jsonify({"error": "Invalid required_by date."}), 400
        req["required_by"] = sanitize_text(payload["required_by"], 20)

    req["updated_at"] = utc_now_iso()
    store.put_item("requests", req)
    return jsonify({"message": "Request updated.", "item": req})


@app.route("/api/requests/<request_id>", methods=["DELETE"])
@api_auth_required(roles=("admin", "recipient"))
def api_delete_request(user: dict[str, Any], request_id: str):
    req = store.get_by_id("requests", request_id)
    if not req:
        return jsonify({"error": f"Request '{request_id}' not found."}), 404
    if user["role"] == "recipient":
        if req.get("recipient_user_id") != user["user_id"]:
            return jsonify({"error": "Forbidden."}), 403
        if req.get("status") not in ("pending", "cancelled"):
            return jsonify({"error": "Only pending or cancelled requests can be deleted."}), 400

    # Release any reserved inventory lots back to available
    for uid in req.get("assigned_unit_ids") or []:
        lot = store.get_by_id("inventory", uid)
        if lot and lot.get("status") == "reserved":
            lot["status"] = "available"
            lot["updated_at"] = utc_now_iso()
            store.put_item("inventory", lot)

    store.delete_item("requests", request_id)
    return jsonify({"message": f"Request {request_id} deleted."})


@app.route("/api/requests/<request_id>/matches", methods=["GET"])
@api_auth_required(roles=("admin",))
def api_match_request(user: dict[str, Any], request_id: str):
    req = store.get_by_id("requests", request_id)
    if not req:
        return jsonify({"error": f"Request '{request_id}' not found."}), 404
    return jsonify(match_request_resources(req))


@app.route("/api/requests/<request_id>/pledge", methods=["POST"])
@api_auth_required(roles=("donor",))
def api_pledge_request(user: dict[str, Any], request_id: str):
    req = store.get_by_id("requests", request_id)
    if not req:
        return jsonify({"error": f"Request '{request_id}' not found."}), 404
    if req.get("status") not in ("pending", "matching"):
        return jsonify({"error": "This request is no longer open for donor pledges."}), 400
    donor = store.get_by_id("donors", user.get("donor_id", ""))
    if not donor:
        return jsonify({"error": "Donor profile not found for this account."}), 400
    donor = compute_donor_eligibility(donor)
    compat = compatible_donor_groups(req["blood_group"], req.get("component", "Packed RBC"))
    if donor["blood_group"] not in compat:
        return jsonify({
            "error": f"Your blood group ({donor['blood_group']}) is not compatible with {req['blood_group']} {req['component']}."
        }), 400
    if not donor.get("is_eligible_by_date"):
        return jsonify({
            "error": f"You are currently in donation cooldown until {donor['eligible_next_date']}."
        }), 400

    pledges = list(req.get("pledged_donor_ids") or [])
    if donor["donor_id"] in pledges:
        return jsonify({"message": "You have already pledged for this request.", "item": req}), 200

    pledges.append(donor["donor_id"])
    req["pledged_donor_ids"] = pledges
    if req["status"] == "pending":
        req["status"] = "matching"
    req["updated_at"] = utc_now_iso()
    store.put_item("requests", req)

    notifier.send(
        event_type="DONOR_PLEDGE_RECEIVED",
        subject=f"Donor Pledge Confirmed for {req['request_id']}",
        message=(
            f"{donor['full_name']} ({donor['blood_group']}, {donor['donor_id']}) pledged to donate "
            f"for {req['hospital_name']} ({req['blood_group']} {req['component']})."
        ),
        blood_group=req["blood_group"],
        target_role="admin",
        target_user_id=req.get("recipient_user_id", ""),
    )
    return jsonify({"message": "Thank you! Your pledge has been sent to the hospital coordinator.", "item": req})


@app.route("/api/requests/<request_id>/action", methods=["POST"])
@api_auth_required(roles=("admin", "recipient"))
def api_request_action(user: dict[str, Any], request_id: str):
    """Execute workflow transitions: approve, dispatch, fulfill, reject, cancel."""
    req = store.get_by_id("requests", request_id)
    if not req:
        return jsonify({"error": f"Request '{request_id}' not found."}), 404

    payload = request.get_json(silent=True) or {}
    action = sanitize_text(payload.get("action"), 20).lower()
    notes = sanitize_text(payload.get("admin_notes") or payload.get("reason"), 400)
    selected_unit_ids = payload.get("unit_ids") or []

    if user["role"] == "recipient":
        if action != "cancel" or req.get("recipient_user_id") != user["user_id"]:
            return jsonify({"error": "Recipients can only cancel their own open requests."}), 403
        if req.get("status") not in ("pending", "matching", "approved"):
            return jsonify({"error": "This request can no longer be cancelled."}), 400

    now = utc_now_iso()

    if action == "approve":
        if req.get("status") not in ("pending", "matching"):
            return jsonify({"error": "Only pending or matching requests can be approved."}), 400
        assigned = list(req.get("assigned_unit_ids") or [])
        reserved_qty = 0
        affected_groups: set[str] = set()

        # If specific units selected, reserve them; otherwise auto-select FEFO compatible units
        candidate_ids = [str(uid) for uid in selected_unit_ids] if selected_unit_ids else []
        if not candidate_ids:
            matches = match_request_resources(req)["inventory_matches"]
            needed = int(req.get("units_needed", 1))
            acc = 0
            for m in matches:
                if acc >= needed:
                    break
                candidate_ids.append(m["unit_id"])
                acc += int(m.get("quantity", 0))

        for uid in candidate_ids:
            lot = store.get_by_id("inventory", uid)
            if not lot or lot.get("status") != "available":
                continue
            lot["status"] = "reserved"
            lot["notes"] = (lot.get("notes", "") + f" | Reserved for {request_id}").strip(" |")
            lot["updated_at"] = now
            store.put_item("inventory", lot)
            if uid not in assigned:
                assigned.append(uid)
            reserved_qty += int(lot.get("quantity", 0))
            affected_groups.add(lot.get("blood_group", ""))

        req["assigned_unit_ids"] = assigned
        req["status"] = "approved"
        if notes:
            req["admin_notes"] = notes
        elif assigned:
            req["admin_notes"] = f"Approved and reserved lot(s): {', '.join(assigned)} ({reserved_qty} unit(s))."
        req["updated_at"] = now
        store.put_item("requests", req)

        for bg in affected_groups:
            check_and_notify_low_stock(bg)

        subject = f"Request {request_id} Approved & Units Reserved"
        msg = f"Request {request_id} ({req['blood_group']} {req['component']}) for {req['hospital_name']} has been approved. Reserved lots: {', '.join(assigned) or 'Manual coordination'}."

    elif action == "dispatch":
        if req.get("status") not in ("pending", "matching", "approved"):
            return jsonify({"error": "Cannot dispatch a request in its current status."}), 400
        dispatched_qty = 0
        affected_groups = set()
        unit_list = list(req.get("assigned_unit_ids") or [])
        if selected_unit_ids:
            for uid in selected_unit_ids:
                if uid not in unit_list:
                    unit_list.append(uid)
        for uid in unit_list:
            lot = store.get_by_id("inventory", uid)
            if lot and lot.get("status") in ("available", "reserved"):
                lot["status"] = "dispatched"
                lot["updated_at"] = now
                store.put_item("inventory", lot)
                dispatched_qty += int(lot.get("quantity", 0))
                affected_groups.add(lot.get("blood_group", ""))
        req["assigned_unit_ids"] = unit_list
        req["units_fulfilled"] = max(int(req.get("units_fulfilled", 0)), dispatched_qty or int(req.get("units_needed", 0)))
        req["status"] = "dispatched"
        if notes:
            req["admin_notes"] = notes
        req["updated_at"] = now
        store.put_item("requests", req)
        for bg in affected_groups:
            check_and_notify_low_stock(bg)

        subject = f"Blood Units Dispatched for {request_id}"
        msg = f"Cold-chain dispatch initiated for {request_id} to {req['hospital_name']}. Fulfilled quantity: {req['units_fulfilled']} unit(s)."

    elif action == "fulfill":
        if req.get("status") not in ("approved", "dispatched", "matching", "pending"):
            return jsonify({"error": "Cannot fulfill a rejected or cancelled request."}), 400
        for uid in req.get("assigned_unit_ids") or []:
            lot = store.get_by_id("inventory", uid)
            if lot and lot.get("status") in ("available", "reserved"):
                lot["status"] = "dispatched"
                lot["updated_at"] = now
                store.put_item("inventory", lot)
        req["units_fulfilled"] = int(req.get("units_needed", 1))
        req["status"] = "fulfilled"
        if notes:
            req["admin_notes"] = notes
        req["updated_at"] = now
        store.put_item("requests", req)
        check_and_notify_low_stock(req["blood_group"])

        subject = f"Request {request_id} Fulfilled"
        msg = f"Request {request_id} at {req['hospital_name']} is marked fulfilled ({req['units_fulfilled']} unit(s))."

    elif action in ("reject", "cancel"):
        # Release any reserved inventory lots back to available
        for uid in req.get("assigned_unit_ids") or []:
            lot = store.get_by_id("inventory", uid)
            if lot and lot.get("status") == "reserved":
                lot["status"] = "available"
                lot["updated_at"] = now
                store.put_item("inventory", lot)
        req["assigned_unit_ids"] = []
        req["status"] = "rejected" if action == "reject" else "cancelled"
        if notes:
            req["admin_notes"] = notes
        req["updated_at"] = now
        store.put_item("requests", req)

        subject = f"Request {request_id} {req['status'].capitalize()}"
        msg = f"Request {request_id} ({req['blood_group']} {req['component']}) was {req['status']}. Note: {notes or 'No additional reason provided.'}"

    else:
        return jsonify({"error": "Invalid action. Allowed: approve, dispatch, fulfill, reject, cancel."}), 400

    notifier.send(
        event_type="REQUEST_STATUS_UPDATED",
        subject=subject,
        message=msg,
        blood_group=req["blood_group"],
        target_role="recipient",
        target_user_id=req.get("recipient_user_id", ""),
    )
    return jsonify({"message": f"Request {request_id} updated to '{req['status']}'.", "item": req})


# ---------------------------------------------------------------------------
# API: Partner Blood Banks & Hospitals (CRUD)
# ---------------------------------------------------------------------------

@app.route("/api/centers", methods=["GET"])
@api_auth_required()
def api_list_centers(user: dict[str, Any]):
    centers = store.list_all("centers")
    inv = refresh_inventory_expiry_flags(store.list_all("inventory"))
    stock_by_center: dict[str, int] = {}
    for item in inv:
        if item.get("effective_status") == "available":
            cname = item.get("center_name", "")
            stock_by_center[cname] = stock_by_center.get(cname, 0) + int(item.get("quantity", 0))
    enriched = []
    for c in centers:
        copy = dict(c)
        copy["available_units"] = stock_by_center.get(c.get("name", ""), 0)
        enriched.append(copy)
    return jsonify({"items": enriched, "count": len(enriched)})


@app.route("/api/centers", methods=["POST"])
@api_auth_required(roles=("admin",))
def api_create_center(user: dict[str, Any]):
    payload = request.get_json(silent=True) or {}
    name = sanitize_text(payload.get("name"), 140)
    city = sanitize_text(payload.get("city"), 80)
    if len(name) < 3 or not city:
        return jsonify({"error": "Center name and city are required."}), 400
    try:
        cap = int(payload.get("capacity_units", 200))
    except (TypeError, ValueError):
        return jsonify({"error": "Capacity must be an integer."}), 400
    center = {
        "center_id": make_id("CTR"),
        "name": name,
        "type": sanitize_text(payload.get("type"), 80) or "Hospital Transfusion Center",
        "city": city,
        "address": sanitize_text(payload.get("address"), 200),
        "phone": sanitize_text(payload.get("phone"), 30),
        "emergency_hotline": sanitize_text(payload.get("emergency_hotline"), 30),
        "hours": sanitize_text(payload.get("hours"), 80) or "24/7 Emergency Operations",
        "email": sanitize_text(payload.get("email"), 120),
        "capacity_units": cap,
        "created_at": utc_now_iso(),
    }
    store.put_item("centers", center)
    return jsonify({"message": "Partner center added.", "item": center}), 201


@app.route("/api/centers/<center_id>", methods=["PUT"])
@api_auth_required(roles=("admin",))
def api_update_center(user: dict[str, Any], center_id: str):
    existing = store.get_by_id("centers", center_id)
    if not existing:
        return jsonify({"error": f"Center '{center_id}' not found."}), 404
    payload = request.get_json(silent=True) or {}
    for field, limit in [
        ("name", 140), ("type", 80), ("city", 80), ("address", 200),
        ("phone", 30), ("emergency_hotline", 30), ("hours", 80), ("email", 120),
    ]:
        if field in payload:
            existing[field] = sanitize_text(payload[field], limit)
    if "capacity_units" in payload:
        try:
            existing["capacity_units"] = int(payload["capacity_units"])
        except (TypeError, ValueError):
            return jsonify({"error": "Capacity must be an integer."}), 400
    store.put_item("centers", existing)
    return jsonify({"message": "Center updated.", "item": existing})


@app.route("/api/centers/<center_id>", methods=["DELETE"])
@api_auth_required(roles=("admin",))
def api_delete_center(user: dict[str, Any], center_id: str):
    if not store.delete_item("centers", center_id):
        return jsonify({"error": f"Center '{center_id}' not found."}), 404
    return jsonify({"message": f"Center {center_id} deleted."})


# ---------------------------------------------------------------------------
# API: SNS Notifications & Broadcast Alerts
# ---------------------------------------------------------------------------

@app.route("/api/notifications", methods=["GET"])
@api_auth_required()
def api_list_notifications(user: dict[str, Any]):
    event_type = sanitize_text(request.args.get("event_type"), 60).upper()
    rows = sorted(
        store.list_all("notifications"), key=lambda n: n.get("created_at", ""), reverse=True
    )

    if user["role"] == "donor":
        donor = store.get_by_id("donors", user.get("donor_id", "")) if user.get("donor_id") else None
        donor_bg = donor.get("blood_group") if donor else ""
        rows = [
            n for n in rows
            if n.get("target_role") in ("all", "donor")
            or n.get("target_user_id") == user["user_id"]
            or (donor_bg and n.get("blood_group") == donor_bg)
        ]
    elif user["role"] == "recipient":
        rows = [
            n for n in rows
            if n.get("target_role") in ("all", "recipient") or n.get("target_user_id") == user["user_id"]
        ]

    if event_type:
        rows = [n for n in rows if n.get("event_type") == event_type]

    return jsonify({
        "items": rows,
        "count": len(rows),
        "mode": store.mode,
        "sns_configured": bool(SNS_TOPIC_ARN and store.mode == "aws"),
    })


@app.route("/api/notifications/broadcast", methods=["POST"])
@api_auth_required(roles=("admin",))
def api_broadcast_notification(user: dict[str, Any]):
    payload = request.get_json(silent=True) or {}
    subject = sanitize_text(payload.get("subject"), 100)
    message = sanitize_text(payload.get("message"), 600)
    blood_group = sanitize_text(payload.get("blood_group"), 5).upper()
    target_role = sanitize_text(payload.get("target_role"), 20).lower() or "all"

    if len(subject) < 4:
        return jsonify({"error": "Broadcast subject must be at least 4 characters."}), 400
    if len(message) < 8:
        return jsonify({"error": "Broadcast message must be at least 8 characters."}), 400
    if blood_group and blood_group not in BLOOD_GROUPS:
        return jsonify({"error": "Invalid blood group filter."}), 400
    if target_role not in ("all", "donor", "recipient", "admin"):
        return jsonify({"error": "Invalid target audience."}), 400

    record = notifier.send(
        event_type="BROADCAST_ALERT",
        subject=subject,
        message=message,
        blood_group=blood_group,
        target_role=target_role,
    )
    return jsonify({"message": "Alert broadcast processed.", "item": record}), 201


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    host = os.environ.get("HOST", "127.0.0.1")
    port = int(os.environ.get("PORT", "5000"))
    debug_flag = os.environ.get("FLASK_DEBUG", "0") == "1"
    logger.info("Starting BloodBridge in %s mode on http://%s:%s", store.mode.upper(), host, port)
    app.run(host=host, port=port, debug=debug_flag)
