# LightMQ

A lightweight, REST-based message queue.

## Overview

LightMQ is a simple message queue that uses HTTP/REST as its transport protocol. No special client libraries needed — any HTTP client works.

## Core Concepts

- **Queue** — a named FIFO channel that holds messages
- **Message** — a payload (JSON) pushed to a queue and consumed by readers
- **Consumer** — pulls messages from a queue via REST

## API

### Queues

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/queues` | Create a queue |
| GET | `/queues` | List all queues |
| DELETE | `/queues/:name` | Delete a queue |

### Messages

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/queues/:name/messages` | Publish a message |
| GET | `/queues/:name/messages` | Consume next message |

## Tech Stack

- Language: TBD
- Storage: In-memory (with optional persistence)
- Protocol: HTTP/REST + JSON

## Goals

1. Minimal setup — single binary, no dependencies
2. Simple REST API — works with curl
3. Lightweight — low memory and CPU footprint
