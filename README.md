# OlympicRecord

A Java and PostgreSQL service that manages sports and athletes, computes statistics, and recommends sports based on athletes with similar interests.

## Features
- **Management:** add and delete athletes and sports, join or leave a sport, record or cancel medals, manage friendships and observer payments.
- **Participants and observers:** active athletes compete; inactive athletes observe and pay a fee.
- **Statistics:** medals per athlete and per country, sport income, best country, most popular city and top-rated athletes (gold 3, silver 2, bronze 1).
- **Recommendations:** "close" athletes share at least half of your sports. Up to three sports that are common among them, and new to you, are suggested.

## Database design
- **Tables:** `Sport`, `Athlete`, `Medals`, `ObserveOrParticipate`, `Friends`
- Primary and foreign keys, `CHECK` constraints and cascading deletes enforce data integrity.
- SQL views support the medal, ranking and city statistics.

## Project structure
| Path | Content |
|---|---|
| `src/main/java/olympic/Solution.java` | Database schema and service operations (JDBC) |
| `src/main/java/olympic/business/` | `Athlete`, `Sport`, `ReturnValue` |
| `src/main/java/olympic/data/` | Database connection and error codes |
| `src/test/java/olympic/` | JUnit tests |

## Setup
Requires Java 8 or later, Maven and PostgreSQL.

1. Create a PostgreSQL database and user.
2. Set their details in `src/main/resources/config.properties`.
3. Run the tests:
```bash
mvn test
```

## Background
Database Management Systems course project (236363) at the Technion.
