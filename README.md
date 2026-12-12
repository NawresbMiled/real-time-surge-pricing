# 🚕 Real-Time Surge Pricing with Kafka and Flink
 
**How accurately and how fast can a streaming pipeline price every taxi zone, every minute, when events arrive late and machines fail?**
 
The pipeline replays real New York City Uber trips into Apache Kafka, computes a surge multiplier per zone and minute in Flink SQL, and checks every price against a PySpark batch baseline.
 
> The pricing rule is a simplified teaching model. It is not Uber's algorithm.
 
<img src="C:\Users\Nawres\Desktop\Master Big Data Analytics\S2\Introduction to Big Data\Final project\Surge_pricing_project\images" width="400" alt="Live dashboard showing the top zones by surge and the city-wide average">
 
## 🏗️ Architecture
 
<img src="C:\Users\Nawres\Desktop\Master Big Data Analytics\S2\Introduction to Big Data\Final project\Surge_pricing_project\images" width="400" alt="Trip data flows through a Python producer, Kafka, Flink SQL and back to Kafka">
 
## 📊 Key results
 
**1. Waiting longer for late events gives more accurate but slower prices**
 
| Watermark wait | Demand captured | Same price as batch | Median delay* |
|---:|---:|---:|---:|
| 0 s | 97.71% | 95.78% | 17.0 s |
| 5 s | 98.20% | 96.61% | 22.2 s |
| 30 s | 99.46% | 99.01% | 49.6 s |
| 60 s | 100.00% | 100.00% | 75.7 s |
 
<img src="images/watermark_results.png" width="700" alt="Accuracy and delay by watermark wait">
 
**2. After a worker failure, only exactly-once output avoided duplicates**
 
| Configuration | Correct prices | Duplicates | Median delay* |
|---|---:|---:|---:|
| No checkpoints | 100% | 77,361 | 987.4 s |
| Checkpoints | 100% | 7,813 | 81.8 s |
| Checkpoints + exactly-once | 100% | 0 | 128.4 s |
 
<img src="images/failure_results.png" width="700" alt="Duplicates and delay for the three configurations">
 
*\*Delays are in simulated seconds of the replayed day.*
 
## 🗂️ Data
 
[NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), High Volume For-Hire Vehicle records, September 2026.
 
- 20,987,681 trips in the monthly file
- 3,687,528 Uber trips for 14–20 September after cleaning
- Test day: 933,102 events, 5% deliberately delayed by 5 to 60 seconds
 
The data is not stored in this repository.
 
## 📁 Repository
 
| Path | Content |
|---|---|
| `notebooks/batch_baseline.ipynb` | PySpark cleaning and batch baseline |
| `producer/producer.py` | Replays trips into Kafka |
| `flink/sql/` | Streaming job and reliability settings |
| `demo/server.py` | Live dashboard with a "crash worker" button |
| `compose.yaml` | Kafka and Flink containers |
| `results/` | Experiment results |
 
## ⚠️ Limitations
 
- Pickups are only a proxy for available drivers
- Quiet zones are noisy: a few requests can push surge to the 3.0 cap
- Late events are simulated, and each setting was run once
- One Kafka broker and one Flink worker, so scale was not tested
- The helper Docker image and experiment scripts are not included, so the repository does not run end to end as it stands
 
## 🚀 Next steps
 
- Repeat each experiment several times
- Test with more partitions and workers
- Require a minimum demand before applying surge
 
**Tools:** Apache Kafka · Apache Flink SQL · PySpark · Python · Docker
 
---
*Big data course project, Bahçeşehir University, by Nawres Ben Miled.*
 
