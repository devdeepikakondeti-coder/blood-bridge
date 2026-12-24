# blood-bridge
# 🩸 BloodBridge
### Every Drop Matters. Every Second Counts.

<p align="center">
  <img src="https://img.shields.io/badge/Project-BloodBridge-red?style=for-the-badge&logo=heart&logoColor=white" />
  <img src="https://img.shields.io/badge/Python-3.x-blue?style=for-the-badge&logo=python&logoColor=white" />
  <img src="https://img.shields.io/badge/Flask-Backend-black?style=for-the-badge&logo=flask" />
  <img src="https://img.shields.io/badge/AWS-Cloud-orange?style=for-the-badge&logo=amazonaws" />
</p>

<p align="center">
  <b>Connecting Blood Donors, Blood Banks & Hospitals Through the Power of Cloud Technology.</b>
</p>

---

## 🌟 About The Project

**BloodBridge** is a centralized blood bank, donor, and emergency blood request coordination platform designed to make blood availability and emergency coordination more efficient.

In critical situations, finding the right blood group at the right time can make a life-changing difference.

BloodBridge bridges the gap between blood donors, recipients, hospitals, and blood banks by providing a unified platform for managing blood donations, monitoring inventory, matching compatible donors, and coordinating emergency blood requests.

Our mission is simple:

**"Turning Technology Into Lifelines."**

## 🎯 Project Objectives

- 🩸 Simplify blood donation and donor registration.
- 🏥 Connect hospitals with available blood resources.
- 🚨 Coordinate urgent and critical blood requests.
- 🔍 Identify compatible donors using blood group compatibility.
- 📦 Monitor blood inventory and expiry dates.
- ☁️ Utilize AWS cloud services for scalable data management.
- 📢 Generate alerts for emergencies and low-stock situations.

## ✨ Key Features

| Feature | Description |
|---|---|
| 👤 User Management | Role-based accounts for Admin, Donor and Recipient |
| 🩸 Donor Management | Register and manage donor profiles |
| 🔍 Blood Matching | Match compatible donors and blood inventory |
| 🚨 Emergency Requests | Create and track urgent blood requests |
| 📦 Inventory Management | Monitor available, reserved and expired blood units |
| ⏳ Expiry Tracking | Identify blood units approaching expiry |
| 📢 Smart Notifications | Generate emergency and low-stock alerts |
| 📊 Dashboard | Access role-aware operational information |
| 📄 CSV Export | Export blood inventory records |
| ☁️ AWS Integration | Store application data using DynamoDB and send alerts through SNS |

## ☁️ AWS Architecture

BloodBridge supports two operating modes:

**1. Local Demo Mode**
- JSON-based local data storage.
- Thread-safe data persistence.
- Simulated SNS notification logging.
- Useful for development and demonstrations.

**2. AWS Cloud Mode**
- **Amazon DynamoDB:** Persistent cloud database.
- **Amazon SNS:** Notification and alert publishing.
- **AWS IAM:** Credential-based access through the AWS credential provider chain.

### Technology Stack

| Technology | Purpose |
|---|---|
| Python | Backend programming |
| Flask | Web application framework |
| Boto3 | AWS service integration |
| Amazon DynamoDB | Cloud database |
| Amazon SNS | Notifications and alerts |
| JSON | Local demo data storage |
| Werkzeug | Password hashing and security |

## 🔄 How BloodBridge Works

1. A donor registers on the platform.
2. A hospital or recipient creates a blood request.
3. The system checks blood group compatibility.
4. Available inventory and eligible donors are identified.
5. Donors can pledge support for compatible requests.
6. Administrators manage approval, reservation and dispatch.
7. Notifications are generated to keep relevant users informed.

## 🛠️ Installation & Setup

### Prerequisites

- Python 3.x
- pip
- Git
- AWS account (only required for AWS mode)

### Step 1: Clone the Repository

```bash
git clone https://github.com/YOUR_USERNAME/BloodBridge.git
```

### Step 2: Navigate to the Project

```bash
cd BloodBridge
```

### Step 3: Create a Virtual Environment

```bash
python -m venv venv
```

Activate it:

**Windows**
```bash
venv\Scripts\activate
```

**Linux / macOS**
```bash
source venv/bin/activate
```

### Step 4: Install Dependencies

```bash
pip install Flask boto3 python-dotenv
```

### Step 5: Configure Demo Mode

Create a `.env` file in the project directory:

```env
BLOODBRIDGE_MODE=demo
FLASK_SECRET_KEY=your-random-secret-key
```

### Step 6: Run the Application

```bash
python app.py
```

Open your browser and visit:

```text
http://127.0.0.1:5000
```

## 🔐 Security

BloodBridge includes important backend security measures:

- Password hashing using PBKDF2-SHA256.
- Role-based access control.
- Protected API endpoints.
- No hardcoded AWS access keys or secret keys.
- Environment-based configuration.
- HTTP-only session cookies.

**Note:** Configure a strong Flask secret key and replace demonstration credentials before deploying the application. Never commit your `.env` file or real credentials to GitHub.

## 🚀 Future Enhancements

- 📍 Location-based donor discovery.
- 📱 SMS and mobile notifications.
- 🗺️ Real-time blood bank location tracking.
- 📊 Advanced analytics and reporting.
- 🤖 Intelligent donor recommendation.
- 📲 Dedicated mobile application.
- 🔔 Real-time emergency alert system.

## 👥 Team BloodBridge

**Developed with passion, teamwork and a vision to save lives through technology.**

| Team Member | Role |
|---|---|
| Member 1 | Project Development |
| Member 2 | AWS Cloud Integration |
| Member 3 | Backend Development |
| Member 4 | Testing & Documentation |

*Update the names and responsibilities with your actual team details.*

## ❤️ Our Vision

We believe technology should do more than make life easier — it should make a difference.

BloodBridge aims to create a connected ecosystem where donors, hospitals and blood banks work together to make blood accessible when it matters most.

<p align="center">
  <h3>🩸 Donate Blood. Connect Lives. Save Futures.</h3>
  <b>BloodBridge — Because Every Drop Can Save a Life.</b>
</p>

---

<p align="center">
  ⭐ If you like our project, don't forget to star this repository!
</p>

<p align="center">
  Made with ❤️ by Team BloodBridge
</p>
