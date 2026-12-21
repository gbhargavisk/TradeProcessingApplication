TradeProcessingApplication
A Scala-based trade-processing application that uses AMPS for message publishing and subscribing, Jackson for JSON serialization/deserialization, and Microsoft SQL Server for trade storage.
This repository covers the implementation for Task 1 (AMPS trade processing) and Task 4 (CSV-based bulk trade processing).
1. Technologies
   Technology	Purpose
   Scala 2.13.12	Application implementation
   Java 21	JVM runtime/toolchain
   Gradle 8.14.3	Build and dependency management
   AMPS 5.3.5	Message publishing and subscribing
   Jackson Scala module	JSON serialization and deserialization
   Microsoft SQL Server	Trade data storage
   JDBC	Database connectivity
2. Application workflow
   Task 1 — Process individual trades
   `App` creates sample `Trade` objects.
   `TradeJson.toJson` serializes each trade into JSON.
   `TradePublisher` publishes the JSON messages to the AMPS topic `trade-input`.
   `TradeSubscriber` subscribes to `trade-input` and receives the messages.
   `TradeJson.fromJson` deserializes each JSON message into a Scala `Trade`.
   `TradeValidator` validates the trade fields.
   `TradeService` processes the trade. Valid trades are inserted into SQL Server through `TradeRepository`; invalid trades are rejected.
   A `TradeResponse` is serialized to JSON and published to the AMPS topic `trade-responses`.
   `TradeResponseSubscriber` listens to `trade-responses` and prints response totals by status.
   Task 4 — Process trades from a CSV file
   `TradeCsvReader` reads `trades.csv` from the project root, skips the header, and converts each row into a `Trade`.
   `TradeCsvPublisher` serializes the trades to JSON and publishes them to `trade-input`.
   `TradeSubscriber` collects incoming trades into batches of up to 1,000. A scheduled flush also processes a smaller pending batch after the configured interval.
   `TradeService.processTradesBatch` validates the trades, separates valid and invalid records, and sends valid records to `TradeRepository.insertTradesBatch`.
   `TradeRepository` uses JDBC batch execution and a transaction to insert valid trades into SQL Server.
   The subscriber publishes one response per processed trade to `trade-responses`.
   `TradeResponseSubscriber` counts `SUCCESS`, `REJECTED`, `FAILED`, and `DUPLICATE` responses. Its current expected-response limit is 100,000.
3. Project structure
```text
TradeProcessingApplication/
├── app/
│   ├── src/
│   │   ├── main/scala/org/example/
│   │   │   ├── App.scala
│   │   │   ├── TradeCsvPublisher.scala
│   │   │   ├── TradeCsvReader.scala
│   │   │   ├── config/
│   │   │   │   └── DatabaseConfig.scala
│   │   │   ├── json/
│   │   │   │   └── TradeJson.scala
│   │   │   ├── messaging/
│   │   │   │   ├── TradePublisher.scala
│   │   │   │   ├── TradeSubscriber.scala
│   │   │   │   └── TradeResponseSubscriber.scala
│   │   │   ├── model/
│   │   │   │   ├── Trade.scala
│   │   │   │   └── TradeResponse.scala
│   │   │   ├── repository/
│   │   │   │   └── TradeRepository.scala
│   │   │   └── service/
│   │   │       ├── TradeService.scala
│   │   │       └── TradeValidator.scala
│   │   └── test/scala/org/example/
│   │       └── AppSuite.scala
│   └── build.gradle
├── gradle/
│   ├── libs.versions.toml
│   └── wrapper/
├── gradlew
├── gradlew.bat
├── settings.gradle
├── gradle.properties
├── trades.csv                 # Local input file; intentionally git-ignored
└── README.md
```
4. AMPS topics
   Topic	Direction	Purpose
   `trade-input`	Publisher → Subscriber	Incoming trade JSON messages
   `trade-responses`	Subscriber → Response Subscriber	Trade processing result JSON messages
   The application currently connects to:
```text
tcp://localhost:9007/amps/json
```
Make sure the AMPS server is running and listening on this endpoint before starting the application.
5. Database setup
   The application is configured for a local SQL Server Express instance named `SQLEXPRESS` and a database named `TradeDB`.
   The application expects a `Trades` table with these columns:
   Column	Expected type / use
   `tradeId`	Unique trade identifier; should have a primary-key or unique constraint
   `symbol`	Trade symbol
   `quantity`	Integer quantity
   `price`	Trade price
   `side`	`BUY` or `SELL`
   `status`	Trade status, expected to be `NEW` by validation
   Create the database and table in SQL Server before running the application. The unique constraint on `tradeId` is important for detecting duplicate trade IDs.
   Example table definition (adjust the database/table if your existing schema uses different names):
```sql
CREATE DATABASE TradeDB;
GO

USE TradeDB;
GO

CREATE TABLE dbo.Trades (
    tradeId VARCHAR(50) NOT NULL PRIMARY KEY,
    symbol VARCHAR(20) NOT NULL,
    quantity INT NOT NULL,
    price DECIMAL(18, 2) NOT NULL,
    side VARCHAR(10) NOT NULL,
    status VARCHAR(20) NOT NULL
);
```
If `TradeDB` and `dbo.Trades` already exist, do not run the creation statements again. Verify that the existing table has the columns expected by `TradeRepository.scala`.
`DatabaseConfig.scala` reads database credentials from environment variables; credentials are not stored in source code.
Set credentials in Windows PowerShell
Run these commands in the same PowerShell session from which you launch the application:
```powershell
$env:DB_USERNAME = "your_sql_server_username"
$env:DB_PASSWORD = "your_sql_server_password"
```
Replace the example values with your own credentials. Do not commit credentials to GitHub.
6. CSV input for Task 4
   Place a file named `trades.csv` in the project root (the same directory as `gradlew` and `README.md`).
   The CSV must contain the following header and six comma-separated columns:
```csv
tradeId,symbol,quantity,price,side,status
TRD10001,GOOGL,50,175.25,BUY,NEW
TRD10002,AAPL,30,190.50,SELL,NEW
TRD10003,MSFT,20,420.75,BUY,NEW
```
The reader skips the first header row. The current reader expects simple comma-separated values; fields containing quoted commas are not supported.
The repository's `.gitignore` excludes `trades.csv`, so the local bulk input file is not included in Git. Create or copy the required CSV file locally before running Task 4.
7. Build and run
   Prerequisites
   Java JDK 21
   AMPS server available at `localhost:9007`
   SQL Server Express with the expected database/table
   Database environment variables `DB_USERNAME` and `DB_PASSWORD`
   A local `trades.csv` file for Task 4
   Build the project
   Windows:
```powershell
.\gradlew.bat clean build
```
Linux / WSL:
```bash
./gradlew clean build
```
Run Task 1
Start the processes in this order:
Start the AMPS server.
Set `DB_USERNAME` and `DB_PASSWORD`.
Run `TradeResponseSubscriber`.
Run `TradeSubscriber`.
Run `App`.
`App` is the Gradle application entry point. The other Scala objects have their own `main` methods and can be launched from the IDE as application configurations.
Run Task 4
Start the processes in this order:
Start the AMPS server.
Set `DB_USERNAME` and `DB_PASSWORD`.
Ensure `trades.csv` is in the project root.
Run `TradeResponseSubscriber`.
Run `TradeSubscriber`.
Run `TradeCsvPublisher`.
Run the response subscriber before publishing so it is already listening for the responses.
8. Example messages
   Trade JSON published to `trade-input`
```json
{
  "tradeId": "TRD10001",
  "symbol": "GOOGL",
  "quantity": 50,
  "price": 175.25,
  "side": "BUY",
  "status": "NEW"
}
```
Successful response published to `trade-responses`
```json
{
  "tradeId": "TRD10001",
  "status": "SUCCESS",
  "message": "Trade inserted successfully"
}
```
Rejected response
```json
{
  "tradeId": "TRD10002",
  "status": "REJECTED",
  "message": "Quantity must be greater than zero"
}
```
Other response statuses handled by the application include `FAILED` and `DUPLICATE`.
9. Task 4 execution evidence
   In the tested CSV run discussed during development:
   100,000 trade records were loaded and published.
   96,000 valid trades were stored in SQL Server.
   4,000 invalid trades were rejected by validation.
   The database checks showed 96,000 stored rows and 19,200 rows for each of the five tested symbols.
   These are results from that test dataset and run, not guaranteed results for every CSV file. The input CSV is git-ignored and must be supplied separately to reproduce the run.
10. Scope and notes
    This repository documents the implementation for Task 1 and Task 4.
    `AppSuite.scala` currently contains only a basic application-availability test. It is not a comprehensive unit or integration test suite.
    The README does not claim that Tasks 2 or 3 are complete.
    The current response subscriber is configured to stop after receiving 100,000 responses. For the four sample trades in Task 1, it will continue listening after those responses; stop it manually, or change `expectedResponses` to match the run.
    The current code performs JSON deserialization (`TradeJson.fromJson`). JSON deserialization is not cryptographic decryption. If the trainer specifically requires encrypted payloads to be decrypted, that requirement is not implemented in the source files reviewed and should be clarified before claiming it is complete.
11. Key implementation responsibilities
    File / component	Responsibility
    `App.scala`	Publishes sample trades for Task 1
    `TradeCsvReader.scala`	Reads CSV rows into `Trade` objects
    `TradeCsvPublisher.scala`	Publishes CSV trades for Task 4
    `TradePublisher.scala`	Manages AMPS publishing connections
    `TradeSubscriber.scala`	Subscribes, batches, processes and publishes responses
    `TradeJson.scala`	Serializes trades/responses and deserializes incoming trades
    `TradeValidator.scala`	Validates trade fields
    `TradeService.scala`	Coordinates single-trade and batch processing
    `TradeRepository.scala`	Inserts trades into SQL Server using JDBC
    `DatabaseConfig.scala`	Creates SQL Server JDBC connections using environment credentials
    `TradeResponseSubscriber.scala`	Counts processing responses by status