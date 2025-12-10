# Earthquake Data Analysis Pipeline - Microsoft Fabric

A comprehensive data engineering project that implements a **Medallion Architecture** (Bronze-Silver-Gold) using Microsoft Fabric to process and analyze earthquake data from the USGS Earthquake API. This project demonstrates end-to-end data pipeline development, from raw data ingestion to enriched analytics-ready datasets.

##  Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Features](#features)
- [Prerequisites](#prerequisites)
- [Project Structure](#project-structure)
- [Pipeline Stages](#pipeline-stages)
- [Setup Instructions](#setup-instructions)
- [Usage](#usage)
- [Data Flow](#data-flow)
- [Technologies Used](#technologies-used)
- [Visualizations](#visualizations)
- [Future Enhancements](#future-enhancements)

##  Overview

This project processes earthquake data from the [USGS Earthquake API](https://earthquake.usgs.gov/fdsnws/event/1/) and transforms it through three layers of data quality and enrichment:

1. **Bronze Layer**: Raw data ingestion from USGS API
2. **Silver Layer**: Data cleaning and standardization
3. **Gold Layer**: Data enrichment with geocoding and classification

The final dataset is optimized for analytics and visualization in Power BI, providing insights into global earthquake patterns, magnitudes, and significance levels.

## Architecture

This project follows the **Medallion Architecture** pattern, which is a data quality framework that progressively improves data quality through three distinct layers:

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│   BRONZE    │ --> │   SILVER    │ --> │    GOLD     │
│   (Raw)     │     │  (Cleaned)  │     │ (Enriched)  │
└─────────────┘     └─────────────┘     └─────────────┘
```

### Architecture Diagram

![Data Movement Pipeline](images/Data_Movement_Pipeline.png)

*The above diagram illustrates the complete data flow from API ingestion through transformation layers to final analytics-ready data.*

##  Features

- **Automated Data Ingestion**: Fetches earthquake data from USGS API for specified date ranges
- **Data Quality Transformation**: Cleans and standardizes raw JSON data into structured format
- **Geographic Enrichment**: Adds country codes using reverse geocoding
- **Significance Classification**: Categorizes earthquakes by significance level (Low, Moderate, High)
- **Incremental Processing**: Supports append mode for continuous data updates
- **Power BI Integration**: Ready-to-use datasets for visualization and reporting

##  Prerequisites

Before running this project, ensure you have:

- **Microsoft Fabric Workspace** with appropriate permissions
- **Lakehouse** configured in your Fabric workspace
- **Python Environment** with the following libraries:
  - `requests` - For API calls
  - `pyspark` - For data processing (available in Fabric)
  - `reverse-geocoder` - For geographic enrichment
- **Power BI** (optional) - For data visualization

### Installing Dependencies

The `reverse-geocoder` library needs to be installed in your Fabric environment. Refer to the setup image below:

![Install Reverse Geocoder](images/download_reverse_geocodder_in_environment.png)

*Install the reverse-geocoder package in your Microsoft Fabric environment to enable country code lookup functionality.*

##  Project Structure

```
Earthquake_API_MS_Fabric_Project/
│
├── 01 Earthquake Analysis Bronze Notebook.ipynb    # Data ingestion layer
├── 02 Earthquake Analysis Silver Notebook.ipynb    # Data cleaning layer
├── 03 Earthquake Analysis Gold Notebook.ipynb      # Data enrichment layer
├── 2025-12-09_earthquake_data.json                 # Sample raw data file
├── images/                                          # Documentation images
│   ├── Basic_PBI_Report.png
│   ├── Data_Movement_Pipeline.png
│   ├── download_reverse_geocodder_in_environment.png
│   └── Pipeline_Lineage_View.png
└── README.md                                        # This file
```

## Pipeline Stages

### 1. Bronze Layer - Data Ingestion

**Notebook**: `01 Earthquake Analysis Bronze Notebook.ipynb`

**Purpose**: Fetches raw earthquake data from the USGS Earthquake API and stores it in the Lakehouse.

**Key Operations**:
- Configures date range for data extraction (`start_date` and `end_date`)
- Makes API request to USGS FDSN Event Web Service
- Saves raw JSON response to Lakehouse Files directory
- Handles API response errors gracefully

**Output**: Raw JSON file in `/lakehouse/default/Files/{start_date}_earthquake_data.json`

**Code Example**:
```python
start_date='2025-12-01'
end_date = '2025-12-09'

url = f'https://earthquake.usgs.gov/fdsnws/event/1/query?format=geojson&starttime={start_date}&endtime={end_date}'
response = requests.get(url)
if response.status_code == 200:
    data = response.json()['features']
    file_path = f'/lakehouse/default/Files/{start_date}_earthquake_data.json'
    with open(file_path,'w') as file:
        json.dump(data,file,indent=4)
```

### 2. Silver Layer - Data Cleaning & Standardization

**Notebook**: `02 Earthquake Analysis Silver Notebook.ipynb`

**Purpose**: Transforms raw JSON data into a clean, structured format suitable for analysis.

**Key Operations**:
- Reads JSON data using Spark DataFrame
- Extracts nested fields from GeoJSON structure:
  - Coordinates (longitude, latitude, elevation)
  - Event properties (magnitude, place, time, etc.)
- Converts Unix timestamps (milliseconds) to proper TimestampType
- Standardizes column names and data types
- Writes cleaned data to Delta table

**Output**: `earthquake_events_silver` Delta table

**Data Transformations**:
- Flattens nested JSON structure
- Converts time fields from milliseconds to timestamps
- Selects and renames relevant columns
- Ensures proper data types for analytics

**Code Example**:
```python
df_clean = df.\
    select(col('id'),
    col('geometry.coordinates').getItem(0).alias('longitude'),
    col('geometry.coordinates').getItem(1).alias('latitude'),
    col('properties.mag').alias('mag'),
    col('properties.time').alias('time')
    ).\
    withColumn('time', col('time')/1000).\
    withColumn('time', col('time').cast(TimestampType()))
```

### 3. Gold Layer - Data Enrichment

**Notebook**: `03 Earthquake Analysis Gold Notebook.ipynb`

**Purpose**: Enriches cleaned data with additional insights and classifications.

**Key Operations**:
- Reads from Silver layer table
- Adds country codes using reverse geocoding based on coordinates
- Classifies earthquakes by significance level:
  - **Low**: Significance < 100
  - **Moderate**: Significance 100-499
  - **High**: Significance ≥ 500
- Filters data for incremental processing
- Writes enriched data to final Gold table

**Output**: `earthquake_events_gold` Delta table

**Enrichment Features**:
- **Country Code**: Identifies country from latitude/longitude coordinates
- **Significance Classification**: Categorizes earthquake impact level
- **Incremental Processing**: Supports date-based filtering for updates

**Code Example**:
```python
def get_country_code_from_coordinates(lat,lon):
    coordinates = (lat,lon)
    return rg.search(coordinates)[0].get('cc')

get_country_code_from_coordinates_udf = udf(get_country_code_from_coordinates,StringType())

df_with_cc_sig_class = df.\
    withColumn('country_code',get_country_code_from_coordinates_udf(col('latitude'),col('longitude'))).\
    withColumn('significance_class',
        when(col('sig')<100,'Low').
        when((col('sig') >= 100) & (col('sig') < 500),'Moderate').
        otherwise('High')
    )
```

##  Setup Instructions

1. **Create Microsoft Fabric Workspace**
   - Navigate to Microsoft Fabric portal
   - Create a new workspace or use existing one
   - Ensure you have Lakehouse capabilities enabled

2. **Create Lakehouse**
   - In your Fabric workspace, create a new Lakehouse
   - Note the default Files path: `/lakehouse/default/Files/`

3. **Upload Notebooks**
   - Upload all three notebooks to your Fabric workspace
   - Ensure notebooks are connected to your Lakehouse

4. **Install Python Libraries**
   - In your Fabric environment, install `reverse-geocoder` package
   - `requests` and `pyspark` are typically pre-installed

5. **Configure Date Parameters**
   - Update `start_date` and `end_date` variables in each notebook as needed
   - Ensure dates are in 'YYYY-MM-DD' format

##  Usage

### Running the Pipeline

Execute the notebooks in sequential order:

1. **Run Bronze Notebook**
   ```python
   # Set your date range
   start_date='2025-12-01'
   end_date='2025-12-09'
   ```
   - This will fetch and save raw earthquake data

2. **Run Silver Notebook**
   ```python
   # Set the same start_date used in Bronze
   start_date = '2025-12-01'
   ```
   - This will clean and transform the data

3. **Run Gold Notebook**
   ```python
   # Set the same start_date used in previous notebooks
   start_date = '2025-12-01'
   ```
   - This will enrich the data with country codes and classifications

### Querying Results

After running all notebooks, query the Gold table:

```sql
SELECT * FROM earthquake_events_gold
WHERE significance_class = 'High'
ORDER BY mag DESC
```

## Data Flow

The complete data flow through the pipeline:

![Pipeline Lineage View](images/Pipeline_Lineage_View.png)

*Pipeline lineage showing dependencies and data flow between notebooks and tables.*

### Data Flow Steps:

1. **API → Bronze**: USGS API returns GeoJSON → Saved as JSON file
2. **Bronze → Silver**: JSON file → Spark DataFrame → Cleaned → Delta table
3. **Silver → Gold**: Delta table → Enriched with geocoding → Final Delta table
4. **Gold → Power BI**: Delta table → DirectQuery or Import → Visualizations

## Technologies Used

- **Microsoft Fabric**: Unified analytics platform
- **PySpark**: Distributed data processing
- **Python**: Programming language
- **USGS Earthquake API**: Data source
- **Reverse Geocoder**: Geographic enrichment library
- **Delta Lake**: Storage format for tables
- **Power BI**: Data visualization and reporting

## Visualizations

### Power BI Report

![Basic Power BI Report](images/Basic_PBI_Report.png)

*Sample Power BI report showing earthquake data visualizations including magnitude distribution, geographic locations, and significance classifications.*

The Gold table can be directly connected to Power BI for creating interactive dashboards with:
- Geographic maps showing earthquake locations
- Magnitude distribution charts
- Significance level breakdowns
- Time series analysis
- Country-wise aggregations

##  Future Enhancements

Potential improvements and extensions:

- [ ] **Automated Scheduling**: Set up Fabric pipelines for daily/hourly data updates
- [ ] **Data Quality Checks**: Add validation rules and data quality metrics
- [ ] **Alerting System**: Notify on high-magnitude earthquakes
- [ ] **Historical Analysis**: Add time-series forecasting and trend analysis
- [ ] **Multi-source Integration**: Combine with other seismic data sources
- [ ] **Real-time Processing**: Implement streaming for near-real-time updates
- [ ] **Advanced Geocoding**: Add city/region-level location details
- [ ] **ML Models**: Predict earthquake patterns and magnitudes

##  Data Schema

### Gold Table Schema

| Column | Type | Description |
|--------|------|-------------|
| `id` | String | Unique earthquake event identifier |
| `longitude` | Double | Longitude coordinate |
| `latitude` | Double | Latitude coordinate |
| `elevation` | Double | Depth/elevation in kilometers |
| `title` | String | Event title (e.g., "M 4.5 - 10km E of Los Angeles") |
| `place_description` | String | Human-readable location description |
| `sig` | Integer | Significance value (0-1000) |
| `mag` | Double | Earthquake magnitude |
| `magType` | String | Magnitude type (ml, mb, mw, etc.) |
| `time` | Timestamp | Event occurrence time |
| `updated` | Timestamp | Last update time |
| `country_code` | String | ISO country code (added in Gold layer) |
| `significance_class` | String | Classification: Low/Moderate/High (added in Gold layer) |

##  Contributing

This is a personal project, but suggestions and improvements are welcome!

## License

This project is for educational and demonstration purposes.

## References

- [USGS Earthquake API Documentation](https://earthquake.usgs.gov/fdsnws/event/1/)
- [Microsoft Fabric Documentation](https://learn.microsoft.com/en-us/fabric/)
- [Medallion Architecture Pattern](https://www.databricks.com/glossary/medallion-architecture)

## Author

**Shreyansh Singh**

##  Credits & Acknowledgments

This project was developed following a tutorial and guidance from:


- **Instructor**: [Malvik Vaghadia (@malvik01)](https://github.com/malvik01) - Pathfinder Analytics

Special thanks to Malvik Vaghadia for creating comprehensive tutorials on Microsoft Fabric and data engineering practices. The project structure and implementation approach were inspired by his excellent teaching materials.

---

**Note**: This project demonstrates best practices for data engineering using Microsoft Fabric and the medallion architecture pattern. Ensure you have appropriate permissions and follow your organization's data governance policies when deploying to production environments.

