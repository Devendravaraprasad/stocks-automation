# Dockerized Data Pipeline – Dagster + Postgres (Alpha Vantage)

This project fetches daily stock data from Alpha Vantage and stores it in PostgreSQL
via a Dagster job scheduled daily. Robust retries + idempotent upserts included.

## Prerequisites
- Docker + Docker Compose
- Alpha Vantage API key: https://www.alphavantage.co/support/#api-key

## Quick Start

1. Create `.env` in the project root:

