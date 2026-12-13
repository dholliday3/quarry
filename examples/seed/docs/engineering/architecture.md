# Architecture

The billing service writes invoices to Postgres and publishes events to the queue.
The search service indexes customer notes nightly. Deploys go out through the release pipeline twice a day.
