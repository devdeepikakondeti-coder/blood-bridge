# BloodBridge — Blood Bank, Donor & Emergency Request Platform

BloodBridge is a centralized full-stack web application built with **Flask**, **Boto3**, **Amazon DynamoDB**, **Amazon SNS**, **Amazon EC2**, and **AWS IAM Roles** to coordinate blood donors, blood inventory, and emergency hospital requests through a secure, role-based interface.

---

## 1. Problem Statement

Blood banks and hospitals need an efficient way to manage blood donors, emergency requests, and available blood inventory. Manual coordination delays responses to urgent blood requirements and makes it difficult to maintain accurate donor eligibility and inventory records. BloodBridge solves this by connecting **Administrators**, **Donors**, and **Recipients / Hospitals** on one unified platform with automated ABO/Rh compatibility matching, FEFO (First Expired, First Out) inventory tracking, and real-time SNS alerts.

## 2. Key Features

- **Role-Based Access Control (`admin`, `donor`, `recipient`)** with PBKDF2-SHA256 password hashing and HttpOnly session cookies.
- **Live Blood Inventory Management:** Full CRUD on blood stock lots across all 8 ABO/Rh groups (`O-`, `O+`, `A-`, `A+`, `B-`, `B+`, `AB-`, `AB+`) and 5 components (`Whole Blood`, `Packed RBC`, `Platelets`, `Plasma`, `Cryoprecipitate`), automatic expiry flags, low-stock threshold alerts, and CSV export.
- **ABO/Rh Compatibility Matching Engine:** Scientifically accurate RBC and Plasma compatibility rules prioritizing exact matches and earliest-expiry lots (FEFO), plus eligible donor recommendations.
- **Emergency Blood Request Workflow:** End-to-end lifecycle (`pending` &rarr; `matching` &rarr; `approved` &rarr; `dispatched` &rarr; `fulfilled` / `rejected` / `cancelled`) with automatic inventory reservation, release on reject/cancel, and one-click donor pledges.
- **Donor Registry & Donation Recording:** Tracks 56-day post-donation cooldown eligibility automatically. Recording a donation automatically creates an available inventory lot with component-appropriate shelf life, increments lifetime donation count, resets cooldown, and triggers an SNS receipt notification.
- **Partner Blood Banks & Hospitals Directory:** Facility CRUD with live available unit aggregation per center.
- **Amazon SNS Alert Engine & Broadcasts:** Automated alerts for critical requests, donor pledges, request status transitions, donation receipts, and low-stock warnings, plus an Admin broadcast tool.
- **Dual Runtime Modes:**
  - **AWS Mode:** Amazon DynamoDB persistence + live Amazon SNS notifications authenticated via IAM Instance Profile / Boto3 default credential chain.
  - **Local Demo Mode:** Persistent, thread-safe atomic JSON datastore (`instance/demo_data.json`) with realistic pre-seeded data and local SNS simulation log.

## 3. Technology Stack

| Layer | Technology |
| :--- | :--- |
| Backend | Python 3.12, Flask 3, Werkzeug, Gunicorn |
| AWS SDK | Boto3, Botocore |
| Database | Amazon DynamoDB (AWS Mode) / Atomic JSON (Local Demo Mode) |
| Notifications | Amazon SNS (AWS Mode) / Local Audit Log Simulator (Demo Mode) |
| Cloud Hosting | Amazon EC2 (with systemd + Gunicorn) |
| Access Management | AWS IAM Roles &amp; EC2 Instance Profiles (Least Privilege) |
| Frontend | HTML5, CSS3 (Responsive Grid), Vanilla JavaScript |

## 4. Project Folder Structure

```text
BLOOD BRIDGE/
├── app.py                        # Complete single-file Flask backend, Boto3 & domain logic
├── requirements.txt              # Python dependencies
├── README.md                     # Documentation & AWS deployment guide
├── .env.example                  # Non-secret environment configuration template
├── .gitignore
├── aws/
│   ├── iam-policy.json           # Least-privilege IAM policy for EC2 instance profile
│   ├── create_aws_resources.sh   # AWS CLI script to create DynamoDB tables & SNS topic
│   └── bloodbridge.service       # systemd unit file for EC2 deployment
├── templates/
│   ├── base.html                 # Authenticated app shell (sidebar + topbar)
│   ├── index.html                # Public landing & live availability portal
│   ├── login.html                # Sign in & donor/recipient registration
│   ├── dashboard.html            # Role-aware command center
│   ├── inventory.html            # Blood inventory CRUD, filters & CSV export
│   ├── donors.html               # Donor registry, self-profile & donation recording
│   ├── requests.html             # Emergency requests, matcher & fulfillment workflow
│   ├── centers.html              # Partner blood banks & hospitals directory
│   └── notifications.html        # SNS notification log & admin broadcast form
├── static/
│   ├── css/
│   │   └── style.css             # Responsive clinical UI design system
│   ├── js/
│   │   └── script.js             # Shared API client, modals, toasts & formatters
│   └── images/
│       ├── logo.svg              # BloodBridge brand icon
│       └── hero-bloodbridge.jpg  # Landing hero visual
└── instance/
    └── demo_data.json            # Auto-seeded persistent local demo database
```

## 5. Application Architecture

```mermaid
flowchart LR
    U["Users (Admin / Donor / Hospital)"] -->|"HTTPS / HTTP"| EC2["Amazon EC2 (Gunicorn + Flask app.py)"]
    EC2 -->|"IAM Instance Profile (No Keys)"| DDB["Amazon DynamoDB (7 Tables)"]
    EC2 -->|"IAM Instance Profile (sns:Publish)"| SNS["Amazon SNS Topic (bloodbridge-alerts)"]
    SNS --> SUB["Email / SMS Subscribers"]
```

In **Local Demo Mode**, `app.py` swaps DynamoDB for a thread-safe atomic JSON file at `instance/demo_data.json` and logs simulated SNS events inside the `notifications` collection.

## 6. DynamoDB Table Design

| Table Name (Env Var) | Partition Key | Sort Key | Global Secondary Index |
| :--- | :--- | :--- | :--- |
| `bloodbridge_users` (`BB_USERS_TABLE`) | `user_id` (S) | — | `email-index` (PK: `email`) |
| `bloodbridge_donors` (`BB_DONORS_TABLE`) | `donor_id` (S) | — | `blood_group-index` (PK: `blood_group`, SK: `availability_status`) |
| `bloodbridge_inventory` (`BB_INVENTORY_TABLE`) | `unit_id` (S) | — | `blood_group-expiry-index` (PK: `blood_group`, SK: `expiry_date`) |
| `bloodbridge_requests` (`BB_REQUESTS_TABLE`) | `request_id` (S) | — | `status-created-index` (PK: `status`, SK: `created_at`) |
| `bloodbridge_donations` (`BB_DONATIONS_TABLE`) | `donor_id` (S) | `donation_id` (S) | — |
| `bloodbridge_notifications` (`BB_NOTIFICATIONS_TABLE`) | `notification_id` (S) | `created_at` (S) | — |
| `bloodbridge_centers` (`BB_CENTERS_TABLE`) | `center_id` (S) | — | — |

Run [`aws/create_aws_resources.sh`](aws/create_aws_resources.sh) to provision all 7 tables (`PAY_PER_REQUEST` billing) and the SNS topic in one command.

## 7. IAM Role & Least-Privilege Policy

1. In the AWS IAM Console, create a policy using [`aws/iam-policy.json`](aws/iam-policy.json) after replacing `<AWS_REGION>` and `<ACCOUNT_ID>` with your values.
2. Create an **IAM Role** for **AWS Service &rarr; EC2** (e.g., `BloodBridgeEC2Role`) and attach the policy.
3. Attach `BloodBridgeEC2Role` to your EC2 instance as its **Instance Profile**.
4. **Never** create or store `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY` in the project or environment files. Boto3 automatically obtains short-lived credentials from the EC2 Instance Metadata Service (IMDSv2).

## 8. Amazon SNS Topic Setup

```bash
aws sns create-topic --region us-east-1 --name bloodbridge-alerts
aws sns subscribe --region us-east-1 \
  --topic-arn arn:aws:sns:us-east-1:<ACCOUNT_ID>:bloodbridge-alerts \
  --protocol email \
  --notification-endpoint coordinator@hospital.org
```

Confirm the subscription email, then set `SNS_TOPIC_ARN` to the topic ARN.

## 9. Local Installation & Execution

### Windows PowerShell

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python app.py
```

Open `http://127.0.0.1:5000` in your browser.

### Pre-Seeded Demo Accounts (Local Demo Mode)

| Role | Email | Password | Capabilities |
| :--- | :--- | :--- | :--- |
| Administrator | `admin@bloodbridge.org` | `Admin@123` | Full CRUD, match/approve/dispatch, record donations, broadcasts |
| Donor (`O-`) | `donor@bloodbridge.org` | `Donor@123` | Profile & cooldown tracking, pledge to compatible appeals, history |
| Recipient | `recipient@bloodbridge.org` | `Recipient@123` | Submit emergency requests, track status, cancel open requests |

## 10. Environment Variable Configuration

Copy `.env.example` to `.env` (or `/etc/bloodbridge.env` on EC2):

| Variable | Description | Default |
| :--- | :--- | :--- |
| `BLOODBRIDGE_MODE` | `auto`, `aws`, or `demo` | `auto` |
| `FLASK_SECRET_KEY` | Random secret key for signing session cookies | ephemeral random (dev) |
| `HOST` / `PORT` | Bind host and port | `127.0.0.1` / `5000` |
| `AWS_REGION` | AWS region for DynamoDB &amp; SNS | `us-east-1` |
| `BB_*_TABLE` | Custom DynamoDB table names | `bloodbridge_*` |
| `SNS_TOPIC_ARN` | Target Amazon SNS topic ARN | empty (simulated) |
| `BB_LOW_STOCK_THRESHOLD` | Low stock warning threshold (units) | `5` |
| `BB_EXPIRY_WARNING_DAYS` | Days before expiry warning triggers | `7` |
| `BB_DONATION_COOLDOWN_DAYS` | Days before next eligible whole-blood donation | `56` |

## 11. Amazon EC2 Deployment Steps

1. Launch an **Amazon Linux 2023** (or Ubuntu 22.04+) EC2 instance with:
   - Attached IAM Role: `BloodBridgeEC2Role`
   - Security Group allowing inbound TCP `22` (your IP), `80` (HTTP), and `443` (HTTPS) — or `5000` for direct testing.
2. SSH into the instance and install runtime packages:
   ```bash
   sudo dnf update -y && sudo dnf install -y python3 python3-pip git
   sudo mkdir -p /opt/bloodbridge && sudo chown ec2-user:ec2-user /opt/bloodbridge
   cd /opt/bloodbridge
   # Upload or clone repository files here
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```
3. Provision AWS resources (from an admin workstation or CloudShell):
   ```bash
   chmod +x aws/create_aws_resources.sh
   AWS_REGION=us-east-1 ./aws/create_aws_resources.sh
   ```
4. Create `/etc/bloodbridge.env` (non-secret config only!):
   ```bash
   sudo tee /etc/bloodbridge.env >/dev/null <<'EOF'
   BLOODBRIDGE_MODE=aws
   AWS_REGION=us-east-1
   FLASK_SECRET_KEY=<generate-with-secrets-token-hex-32>
   SNS_TOPIC_ARN=arn:aws:sns:us-east-1:<ACCOUNT_ID>:bloodbridge-alerts
   BB_USERS_TABLE=bloodbridge_users
   BB_DONORS_TABLE=bloodbridge_donors
   BB_INVENTORY_TABLE=bloodbridge_inventory
   BB_REQUESTS_TABLE=bloodbridge_requests
   BB_DONATIONS_TABLE=bloodbridge_donations
   BB_NOTIFICATIONS_TABLE=bloodbridge_notifications
   BB_CENTERS_TABLE=bloodbridge_centers
   EOF
   sudo chmod 600 /etc/bloodbridge.env
   ```
5. Install and start the systemd service from [`aws/bloodbridge.service`](aws/bloodbridge.service):
   ```bash
   sudo cp aws/bloodbridge.service /etc/systemd/system/bloodbridge.service
   sudo systemctl daemon-reload
   sudo systemctl enable --now bloodbridge
   sudo systemctl status bloodbridge
   ```
6. (Recommended) Place **Nginx** in front as a reverse proxy on port `80/443` forwarding to `http://127.0.0.1:5000`.

## 12. Security Notes

- Zero hardcoded AWS credentials anywhere in Python, HTML, CSS, or JavaScript.
- Frontend never communicates directly with AWS; every request routes through Flask REST APIs with session and role checks.
- All dynamic values rendered into the DOM are escaped via `BB.esc()` to prevent XSS.
- Note: In `BLOODBRIDGE_MODE=demo`, the seeded admin/donor/recipient demo credentials are provided strictly for local evaluation and should not be used in production AWS deployments.

## 13. Testing Checklist

- Public portal (`/`) loads live stock matrix, urgent appeals, and partner centers from `/api/public/summary`.
- Role-based sign-in, registration (with validation), and logout work for Admin, Donor, and Recipient accounts.
- Full CRUD on blood inventory, donors, partner centers, and emergency requests persists across restarts in `instance/demo_data.json`.
- Recording a donation creates an inventory lot, increments donor count, sets cooldown, and emits `DONATION_RECORDED` SNS log.
- Compatibility matcher selects exact & compatible FEFO units; approving reserves them; rejecting/cancelling releases them back to `available`.
- Low-stock and broadcast alerts appear in `/notifications` with delivery status and message ID.
