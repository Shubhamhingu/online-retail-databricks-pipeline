# Online Retail Data Pipeline (Databricks)

This project implements a Medallion Architecture using Databricks:

Bronze:
- Raw streaming ingestion
- Data quality checks

Silver:
- Data cleaning
- Type casting
- Deduplication
- Feature engineering

Gold:
- Business aggregations
- Revenue, orders, customer insights

Tech Stack:
- Databricks
- Delta Live Tables
- PySpark
- Unity Catalog

#### Architecture Diagram
<img src="Online Retail Architecture.png"></img>

This folder defines all source code for the 'Online Retail' pipeline:

- `explorations`: Ad-hoc notebooks used to explore the data processed by this pipeline.
- `transformations`: All dataset definitions and transformations.
- `utilities`: Utility functions and Python modules used in this pipeline.

## Getting Started

To get started, go to the `transformations` folder -- most of the relevant source code lives there:

* By convention, every dataset under `transformations` is in a separate file.
* Take a look at the sample under "sample_users_online_retail.py" to get familiar with the syntax.
  Read more about the syntax at https://docs.databricks.com/ldp/developer/python-ref.
* Use `Run file` to run and preview a single transformation.
* Use `Run pipeline` to run _all_ transformations in the entire pipeline.
* Use `+ Add` in the file browser to add a new data set definition.
* Use `Schedule` to run the pipeline on a schedule!

For more tutorials and reference material, see https://docs.databricks.com/ldp.
