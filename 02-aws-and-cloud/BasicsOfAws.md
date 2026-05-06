# 

## AWS Security

### What is a Key Pair (Login) in AWS?
- A key pair is used to securely log in to your EC2 instance without using a password.

- It consists of two parts:
    1. Public Key (stored by AWS on the server)
        - AWS automatically places this inside your EC2 instance.
        - It acts like a lock.
    2. Private Key (you download as .pem file)
        - You keep this on your machine.
        - It acts like the key to unlock the server.

“A key pair in AWS EC2 is a set of public and private keys used for secure authentication. The public key is stored on the EC2 instance, and the private key is kept by the user. During login via SSH, AWS verifies the private key to grant access instead of using a password.”

### Firewall (Security Groups)

## What is VPC?
- A Amazon VPC is your private network inside AWS. Think of it like: 🏢 Your own data center in the cloud

### Key points:
- You control IP ranges (CIDR blocks like 10.0.0.0/16)
- You decide:
    1. Which resources can talk to each other
    2. Internet access or not

- Fully isolated from other users

### Subnet:
- A subnet is a smaller network inside your VPC.

#### Key Points
- Each subnet belongs to one Availability Zone
- Types:
    1. **Public subnet** → has internet access
    2. **Private subnet** → no direct internet


## AWS Storage

### Elastic Block Store
![Storage Diagram](./resource/aws-storage.png)
## FAQs

### 1. What is VPC, subnet and security groups in AWS cloud?
A VPC is a logically isolated network in AWS. Inside it, subnets divide the network across availability zones. Public IP enables internet access to instances. Security groups act as stateful firewalls controlling inbound and outbound traffic. Rules like 0.0.0.0/0 allow access from anywhere, which is useful but risky and should be restricted in production.

### 2. Explain EBS and it attributes in AWS Cloud?
EBS is a block storage service in AWS used as persistent storage for EC2 instances. The root volume contains the OS. gp3 is a general-purpose SSD offering configurable performance with baseline 3000 IOPS. Encryption can be enabled using KMS, and snapshots can be automated using Data Lifecycle Manager policies.

### 3. Explain difference between EBS, EFS and S3?
Amazon S3 is an object storage service used for scalable and durable storage accessed via APIs. EFS is a fully managed, scalable file system that can be mounted across multiple EC2 instances. FSx provides managed file systems optimized for specific use cases such as Windows workloads or high-performance computing.

### Comparison
| Feature     | EBS         | EFS          | S3              |
| ----------- | ----------- | ------------ | --------------- |
| Type        | Block       | File         | Object          |
| Attach      | One EC2     | Many EC2s    | Via API         |
| Mountable   | ✅           | ✅            | ❌               |
| Scalability | Manual      | Auto         | Infinite        |
| Latency     | 🔥 Very low | Medium       | Higher          |
| Throughput  | High        | Medium       | Very high       |
| Sharing     | ❌           | ✅            | ✅               |
| Cost        | Medium      | High         | Lowest          |
| Durability  | High        | High         | Extreme         |
| Use case    | OS, DB      | Shared files | Storage, backup |


## AWS IAM (Identity and Access Management)
- IAM controls WHO can access WHAT in AWS and HOW
