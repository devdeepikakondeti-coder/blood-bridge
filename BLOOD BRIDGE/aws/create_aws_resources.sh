#!/usr/bin/env bash
# BloodBridge - Provision Amazon DynamoDB tables and Amazon SNS topic
# Requires AWS CLI authenticated via IAM role or configured SSO/profile.
set -euo pipefail

REGION="${AWS_REGION:-us-east-1}"
SNS_TOPIC_NAME="${SNS_TOPIC_NAME:-bloodbridge-alerts}"

echo "Provisioning BloodBridge AWS resources in region: ${REGION}"

# 1. Users table (PK: user_id, GSI: email-index)
aws dynamodb create-table \
  --region "${REGION}" \
  --table-name "${BB_USERS_TABLE:-bloodbridge_users}" \
  --attribute-definitions \
      AttributeName=user_id,AttributeType=S \
      AttributeName=email,AttributeType=S \
  --key-schema AttributeName=user_id,KeyType=HASH \
  --global-secondary-indexes '[
    {
      "IndexName": "email-index",
      "KeySchema": [{"AttributeName": "email", "KeyType": "HASH"}],
      "Projection": {"ProjectionType": "ALL"}
    }
  ]' \
  --billing-mode PAY_PER_REQUEST || echo "Table bloodbridge_users may already exist."

# 2. Donors table (PK: donor_id, GSI: blood_group-index)
aws dynamodb create-table \
  --region "${REGION}" \
  --table-name "${BB_DONORS_TABLE:-bloodbridge_donors}" \
  --attribute-definitions \
      AttributeName=donor_id,AttributeType=S \
      AttributeName=blood_group,AttributeType=S \
      AttributeName=availability_status,AttributeType=S \
  --key-schema AttributeName=donor_id,KeyType=HASH \
  --global-secondary-indexes '[
    {
      "IndexName": "blood_group-index",
      "KeySchema": [
        {"AttributeName": "blood_group", "KeyType": "HASH"},
        {"AttributeName": "availability_status", "KeyType": "RANGE"}
      ],
      "Projection": {"ProjectionType": "ALL"}
    }
  ]' \
  --billing-mode PAY_PER_REQUEST || echo "Table bloodbridge_donors may already exist."

# 3. Inventory table (PK: unit_id, GSI: blood_group-expiry-index)
aws dynamodb create-table \
  --region "${REGION}" \
  --table-name "${BB_INVENTORY_TABLE:-bloodbridge_inventory}" \
  --attribute-definitions \
      AttributeName=unit_id,AttributeType=S \
      AttributeName=blood_group,AttributeType=S \
      AttributeName=expiry_date,AttributeType=S \
  --key-schema AttributeName=unit_id,KeyType=HASH \
  --global-secondary-indexes '[
    {
      "IndexName": "blood_group-expiry-index",
      "KeySchema": [
        {"AttributeName": "blood_group", "KeyType": "HASH"},
        {"AttributeName": "expiry_date", "KeyType": "RANGE"}
      ],
      "Projection": {"ProjectionType": "ALL"}
    }
  ]' \
  --billing-mode PAY_PER_REQUEST || echo "Table bloodbridge_inventory may already exist."

# 4. Requests table (PK: request_id, GSI: status-created-index)
aws dynamodb create-table \
  --region "${REGION}" \
  --table-name "${BB_REQUESTS_TABLE:-bloodbridge_requests}" \
  --attribute-definitions \
      AttributeName=request_id,AttributeType=S \
      AttributeName=status,AttributeType=S \
      AttributeName=created_at,AttributeType=S \
  --key-schema AttributeName=request_id,KeyType=HASH \
  --global-secondary-indexes '[
    {
      "IndexName": "status-created-index",
      "KeySchema": [
        {"AttributeName": "status", "KeyType": "HASH"},
        {"AttributeName": "created_at", "KeyType": "RANGE"}
      ],
      "Projection": {"ProjectionType": "ALL"}
    }
  ]' \
  --billing-mode PAY_PER_REQUEST || echo "Table bloodbridge_requests may already exist."

# 5. Donations history table (PK: donor_id, SK: donation_id)
aws dynamodb create-table \
  --region "${REGION}" \
  --table-name "${BB_DONATIONS_TABLE:-bloodbridge_donations}" \
  --attribute-definitions \
      AttributeName=donor_id,AttributeType=S \
      AttributeName=donation_id,AttributeType=S \
  --key-schema \
      AttributeName=donor_id,KeyType=HASH \
      AttributeName=donation_id,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST || echo "Table bloodbridge_donations may already exist."

# 6. Notifications audit table (PK: notification_id, SK: created_at)
aws dynamodb create-table \
  --region "${REGION}" \
  --table-name "${BB_NOTIFICATIONS_TABLE:-bloodbridge_notifications}" \
  --attribute-definitions \
      AttributeName=notification_id,AttributeType=S \
      AttributeName=created_at,AttributeType=S \
  --key-schema \
      AttributeName=notification_id,KeyType=HASH \
      AttributeName=created_at,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST || echo "Table bloodbridge_notifications may already exist."

# 7. Partner Blood Centers & Hospitals table (PK: center_id)
aws dynamodb create-table \
  --region "${REGION}" \
  --table-name "${BB_CENTERS_TABLE:-bloodbridge_centers}" \
  --attribute-definitions AttributeName=center_id,AttributeType=S \
  --key-schema AttributeName=center_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST || echo "Table bloodbridge_centers may already exist."

# 8. Create SNS topic
TOPIC_ARN=$(aws sns create-topic --region "${REGION}" --name "${SNS_TOPIC_NAME}" --query 'TopicArn' --output text)
echo "SNS Topic ARN: ${TOPIC_ARN}"
echo "Set SNS_TOPIC_ARN=${TOPIC_ARN} in /etc/bloodbridge.env on EC2."
echo "Done."
