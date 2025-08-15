# PhalanxDB - Distributed database built on Hyperswarm

A Node.js implementation with Express server integration built on Hyperswarm. PhalanxDB is designed for integration with cli_debrid and Riven, and is likely not useful in any other context.

## Features

- Hyperswarm peer-to-peer database integration
- Multi-writer Hypercore logs with Hyperbee view
- Multi-service support: track the same infohash across different services
- Cache management:
  - Two-state cache system: 'true' and 'false'
  - Automatic expiry calculation when not explicitly provided:
    - Cached items expire after 7 days from their last modification
    - Uncached items expire after 24 hours from their last modification
  - Cache status and expiry dates are preserved as provided
- Tombstoning: Entries older than 10 days are automatically tombstoned and excluded from syncs and API responses
- Accurate entry counting with incremental change tracking
- Memory-optimized batching and indexing

## API Endpoints

### Health Check

```bash
curl http://localhost:8888/health
```

Returns system health information including database stats, tombstoning status, and swarm information.

### Get All Entries

```bash
curl http://localhost:8888/api/entries
```

Returns all non-tombstoned entries in structured format.

### Get Specific Data by Infohash

```bash
# Get data for a specific infohash (across all services)
curl http://localhost:8888/api/entries/example_hash_123

# Get data for a specific infohash and service
curl http://localhost:8888/api/entries/example_hash_123+real_debrid
```

**Note**: The v4 API uses a different URL format where the service is part of the path parameter separated by `+` (e.g., `infohash+service`).

Example Responses:

1. When querying by infohash alone (all services):
```json
{
  "data": [
    {
      "infohash": "example_hash_123",
      "services": {
        "real_debrid": {
          "cached": true,
          "last_modified": "2024-03-12T12:00:00Z",
          "expiry": "2024-03-19T12:00:00Z"
        },
        "premiumize": {
          "cached": false,
          "last_modified": "2024-03-12T11:00:00Z",
          "expiry": "2024-03-13T11:00:00Z"
        }
      }
    }
  ]
}
```

2. When querying with a specific service:
```json
{
  "data": [
    {
      "infohash": "example_hash_123",
      "services": {
        "real_debrid": {
          "cached": true,
          "last_modified": "2024-03-12T12:00:00Z",
          "expiry": "2024-03-19T12:00:00Z"
        }
      }
    }
  ]
}
```

### Add/Update Data

```bash
curl -X POST http://localhost:8888/api/entries \
  -H "Content-Type: application/json" \
  -d '{
    "data": [
      {
        "infohash": "example_hash_123",
        "services": {
          "real_debrid": {
            "cached": true,
            "expiry": "2024-03-19T12:00:00Z"
          },
          "premiumize": {
            "cached": false,
            "expiry": "2024-03-13T11:00:00Z"
          }
        }
      }
    ]
  }'
```

**Data Validation Requirements:**
- Required fields:
  - `infohash`: must be a string
  - `services`: must be an object with service names as keys
    - Service names should typically be formatted as per the following list:
      - real_debrid
      - premiumize
      - easy_debrid
      - torbox
    - Services will be normalized regardless to lowercase replacing spaces with underscores
  - `cached`: must be a boolean (true or false)
- Optional fields:
  - `expiry`: if provided, must be a valid ISO 8601 timestamp with Z suffix (UTC time)
- Requests missing required fields or containing invalid data types will be rejected
- Entries that are already expired will be automatically rejected

**Note**: The `last_modified` field is automatically set to the current timestamp when entries are created or updated.

### Update Data

```bash
curl -X PUT http://localhost:8888/api/entries \
  -H "Content-Type: application/json" \
  -d '{
    "data": [
      {
        "infohash": "example_hash_123",
        "services": {
          "real_debrid": {
            "cached": true,
            "expiry": "2024-03-19T12:00:00Z"
          }
        }
      }
    ]
  }'
```

Updates existing entries. Entries that are already expired will be automatically rejected.

### Delete Data

```bash
# Delete a specific infohash+service combination
curl -X DELETE http://localhost:8888/api/entries/example_hash_123+real_debrid
```

**Note**: The v4 API requires the full `infohash+service` key for deletion. There is no bulk deletion by infohash alone.

### Debug Information

```bash
curl http://localhost:8888/api/debug
```

Returns comprehensive debug information including:
- Database statistics
- V4 features and architecture details
- Tombstoning configuration
- Entry counts (excluding tombstoned entries)
- Peer information
- Writer statistics

### Entry Statistics

```bash
curl http://localhost:8888/api/stats/entries
```

Returns entry count and related statistics including:
- Current entry count (excluding tombstoned entries)
- Tombstoning configuration
- Last sync information
- Writer details

### Tombstoning Statistics

```bash
curl http://localhost:8888/api/stats/tombstoning
```

Returns detailed tombstoning statistics. **Note**: This endpoint scans all entries and may be slow for large databases.

## Important Notes

- **Tombstoning**: Entries older than 10 days are automatically tombstoned and excluded from all API responses
- **Expired Entries**: New entries that are already expired will be automatically rejected
- **Bulk Operations**: The API supports bulk import for datasets larger than 50 entries
- **URL Format**: Services are specified in the URL path as `infohash+service` rather than query parameters
- **Structured Format**: All requests must use the structured format with a `data` array containing objects with `infohash` and `services` fields

## Links

- https://github.com/rivenmedia/riven
- https://github.com/godver3/cli_debrid
- https://github.com/amark/gun