# Marlin: AI-Driven Marine Data Integration and Prediction Platform  
**Finalized End-to-End Project Plan (Student-Friendly)**

This document presents a **realistic, scalable, and achievable** project plan using **open-source tools and free-tier cloud services**, with **ranked technology recommendations**.

---

## 1. Project Overview

### Objective
Build a unified, AI-driven platform for integrating, analyzing, and visualizing marine data (oceanographic, fisheries, biodiversity) to support research, conservation, and policy-making.

### Key Features
- Real-time and batch data ingestion  
- Data standardization and storage  
- AI/ML models for prediction (species richness, ocean parameters)  
- Interactive dashboards and chatbot  
- Modular, scalable architecture  

---

## 2. End-to-End Project Plan

### Phase 1: Data Ingestion (Weeks 1–3)
**Goal:** Ingest data from diverse sources (PDFs, APIs, web scraping, NetCDF).

#### Data Ingestion Tools

| Task | Recommended Tools (Ranked) | Notes |
|-----|---------------------------|------|
| PDF/Report Parsing | 1. PyPDF2 / pdfplumber<br>2. Tesseract OCR (pytesseract + OpenCV) | pdfplumber for tables, OCR for scanned text |
| Web Scraping | 1. BeautifulSoup + requests<br>2. Scrapy | BeautifulSoup for simplicity, Scrapy for scale |
| API Integration | 1. xarray + netCDF4<br>2. requests + pandas | xarray for oceanographic data |
| Real-time Streaming | 1. Apache Kafka (local or Confluent Cloud free tier)<br>2. AWS Kinesis (free tier) | Kafka for flexibility |

**Output**
- Raw data published to Kafka topics (e.g., `raw_pdfs`, `raw_oceanographic`)

---

### Phase 2: Data Processing & Storage (Weeks 4–6)
**Goal:** Clean, standardize, and store data.

#### Data Processing & Storage Tools

| Task | Recommended Tools (Ranked) | Notes |
|-----|---------------------------|------|
| Data Cleaning | 1. Pandas + NumPy<br>2. Apache Spark (local / Databricks CE) | Spark for large datasets |
| Data Standardization | 1. Custom Python scripts<br>2. OpenRefine | OpenRefine for interactive cleaning |
| Database | 1. PostgreSQL + PostGIS<br>2. MongoDB | PostgreSQL for structured data |
| Data Lake | 1. Local filesystem<br>2. AWS S3 / Google Cloud Storage (free tier) | Cloud for scalability |

**Output**
- Cleaned data stored in PostgreSQL  
- Kafka topics (e.g., `cleaned_fisheries`, `cleaned_oceanographic`)

---

### Phase 3: AI/ML Model Development (Weeks 7–9)
**Goal:** Train predictive models for ocean parameters and species richness.

#### AI/ML Tools

| Task | Recommended Tools (Ranked) | Notes |
|-----|---------------------------|------|
| Model Training | 1. Scikit-learn (RF, Linear Regression)<br>2. TensorFlow / PyTorch | Start simple with scikit-learn |
| Model Deployment | 1. FastAPI<br>2. Flask | FastAPI for async performance |
| Model Versioning | 1. MLflow<br>2. DVC | MLflow for experiment tracking |

**Output**
- Trained models (`.pkl`, `.h5`)  
- REST APIs (e.g., `/predict/species`, `/predict/ocean`)

---

### Phase 4: Dashboard & Chatbot (Weeks 10–11)
**Goal:** Build interactive dashboards and a chatbot.

#### Dashboard & Chatbot Tools

| Task | Recommended Tools (Ranked) | Notes |
|-----|---------------------------|------|
| Dashboard | 1. Plotly Dash<br>2. Streamlit | Dash for advanced interactivity |
| Chatbot | 1. Rasa (open-source)<br>2. Dialogflow (free tier) | Rasa for full NLP control |
| Frontend | 1. React.js<br>2. Vue.js | React for component-based UI |

**Output**
- Interactive dashboards  
- Chatbot for natural language queries

---

### Phase 5: Deployment & Monitoring (Weeks 12–13)
**Goal:** Deploy platform and enable monitoring.

#### Deployment & Monitoring Tools

| Task | Recommended Tools (Ranked) | Notes |
|-----|---------------------------|------|
| Containerization | 1. Docker<br>2. Podman | Docker is beginner-friendly |
| Orchestration | 1. Docker Compose<br>2. Kubernetes (Minikube) | Kubernetes for scalability |
| Cloud Deployment | 1. AWS Free Tier (EC2, S3, RDS)<br>2. Google Cloud Free Tier | AWS has wider ecosystem |
| Monitoring | 1. Prometheus + Grafana<br>2. ELK Stack | Prometheus for metrics |

**Output**
- Cloud-deployed platform  
- Monitoring dashboards

---

### Phase 6: Documentation & Presentation (Week 14)
**Goal:** Final documentation and demo.

#### Documentation Tools

| Task | Recommended Tools (Ranked) | Notes |
|-----|---------------------------|------|
| Documentation | 1. Markdown + GitHub Wiki<br>2. Sphinx | Markdown for simplicity |
| Presentation | 1. PowerPoint / Google Slides<br>2. Jupyter Notebooks | Notebooks for live demos |

**Output**
- README and user guide  
- Slides and demo (video or live)

---

## 3. Recommended Tech Stack Summary

| Category | Top Choice (Student-Friendly) | Alternative (Advanced) |
|--------|-------------------------------|------------------------|
| Data Ingestion | Kafka, PyPDF2, BeautifulSoup, xarray | AWS Kinesis, Scrapy |
| Data Processing | Pandas, PostgreSQL | Spark, MongoDB |
| AI/ML | Scikit-learn, FastAPI | TensorFlow, MLflow |
| Dashboard/Chatbot | Plotly Dash, Rasa | Streamlit, Dialogflow |
| Deployment | Docker, AWS Free Tier | Kubernetes, Google Cloud |
| Monitoring | Prometheus + Grafana | ELK Stack |

---

## 4. Project Timeline

| Phase | Weeks | Key Deliverables |
|-----|------|-----------------|
| Data Ingestion | 1–3 | Kafka topics, raw pipelines |
| Data Processing | 4–6 | Cleaned data, PostgreSQL |
| AI/ML Models | 7–9 | Trained models, APIs |
| Dashboard/Chatbot | 10–11 | Dashboards, chatbot |
| Deployment | 12–13 | Dockerized cloud services |
| Documentation | 14 | README, guide, presentation |