import os
from pathlib import Path
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

# Paths
CERTS_DIR = PROJECT_ROOT / "certs"
MAPREDUCE_DIR = PROJECT_ROOT / "mapreduce"
DATA_TSV_DIR = PROJECT_ROOT / "lichess_tsv"
DOCKER_DIR = PROJECT_ROOT / "docker-hadoop"

# Local MongoDB (Docker with TLS + Auth)
MONGO_LOCAL_HOST = os.getenv("MONGO_LOCAL_HOST", "localhost")
MONGO_LOCAL_PORT = int(os.getenv("MONGO_LOCAL_PORT", "27017"))
MONGO_LOCAL_USER = os.getenv("MONGO_LOCAL_USER", "chess_user")
MONGO_LOCAL_PASSWORD = os.getenv("MONGO_LOCAL_PASSWORD", "ChessLocalPass2026!")
MONGO_LOCAL_DB = os.getenv("MONGO_LOCAL_DB", "chess_analytics")
MONGO_DEMO_DB = os.getenv("MONGO_DEMO_DB", "chess_demo")
MONGO_LOCAL_TLS_CA = PROJECT_ROOT / os.getenv("MONGO_LOCAL_TLS_CA", "certs/ca.pem")

# Cloud MongoDB Atlas (TLS + Auth)
MONGO_ATLAS_URI = os.getenv("MONGO_ATLAS_URI", "").strip()
MONGO_ATLAS_DB = os.getenv("MONGO_ATLAS_DB", "chess_cloud")

# Hadoop / HDFS
HDFS_INPUT_DIR = os.getenv("HDFS_INPUT_DIR", "/user/root/chess_input")
HDFS_FULL_FILE = os.getenv("HDFS_FULL_FILE", "lichess_2015_6_months.tsv")
HDFS_SAMPLE_FILE = os.getenv("HDFS_SAMPLE_FILE", "probka.tsv")
HADOOP_NAMENODE_CONTAINER = os.getenv("HADOOP_NAMENODE_CONTAINER", "namenode")
HADOOP_STREAMING_JAR = "/opt/hadoop-3.2.1/share/hadoop/tools/lib/hadoop-streaming-3.2.1.jar"
