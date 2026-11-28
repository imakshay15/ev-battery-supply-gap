# Deployment

## 1. Local (works now)
```bash
pip install -r requirements-dev.txt
python -m evsg.pipeline all
streamlit run src/evsg/dashboard/app.py
```

## 2. Docker (not run in the build environment)
```bash
docker compose -f docker/docker-compose.yml up --build               # kafka, pipeline, dashboard at http://localhost:8501
docker compose -f docker/docker-compose.yml --profile streaming up producer   # send the synthetic demo news
```
Never copy `.env` or keys into an image. The Dockerfile runs as a normal user.

## 3. AWS with Terraform (not run in the build environment)
Prepare: AWS CLI v2, Terraform 1.5 or newer, the Session Manager plugin. Sign in with your profile (`aws login --profile <name>`), then:
```bash
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars      # set aws_profile and budget_email
terraform init && terraform validate
terraform plan -out tfplan
terraform apply tfplan
```
It creates: an encrypted, versioned, private S3 bucket (HTTPS only), an EC2 Docker host with an IAM role and Session Manager (no SSH),
a scheduled Lambda, a Glue crawler and database, an Athena workgroup (1 GiB scan limit per query) and a monthly budget alarm.

Then:
1. Connect: use the `ssm_connect_command` output. On the server run `sudo -u ec2-user -i`, clone the repo, and run `docker compose -f docker/docker-compose.yml up -d`.
2. Publish gold tables: `aws s3 sync lake/gold s3://<lake_bucket>/gold/`. Then `aws glue start-crawler --name ev-supply-gap-gold-crawler` and query in Athena.
3. Store any API key in Parameter Store (`aws ssm put-parameter --type SecureString ...`). Never in files.
4. Reach the dashboard through a port-forward, not an open port:
   `aws ssm start-session --target <instance-id> --document-name AWS-StartPortForwardingSession --parameters '{"portNumber":["8501"],"localPortNumber":["8501"]}'`
5. Stop paying: `aws ec2 stop-instances --instance-ids <id>`, or `terraform destroy` (this also deletes bucket data).

For teams, move Terraform state to a remote backend (S3 with locking) before sharing the project.

## 4. Spark with Kafka or S3
* Kafka source: start Spark with `--packages org.apache.spark:spark-sql-kafka-0-10_2.13:<spark version>`. The version is the same as `pyspark.__version__`.
* S3A: add `org.apache.hadoop:hadoop-aws:<version>`. The version must match the Hadoop jars shipped with your PySpark (`ls $SPARK_HOME/jars | grep hadoop-client`). On EC2 the instance role is picked up automatically.

## 5. Real Kafka run (suggested first test)
```bash
python -m evsg.streaming.cli produce --file data/samples/news_SYNTHETIC_demo.jsonl
python -m evsg.streaming.cli consume --out data/events/raw
```
The demo file holds four invented sentences, marked synthetic. It is for testing the pipe only.
