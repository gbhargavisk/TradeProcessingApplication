package org.example.config

import java.sql.{Connection, DriverManager}

object DatabaseConfig {

  private val url =
    "jdbc:sqlserver://localhost;instanceName=SQLEXPRESS;databaseName=TradeDB;encrypt=true;trustServerCertificate=true"

  private val username = sys.env("DB_USERNAME")
  private val password = sys.env("DB_PASSWORD")

  def getConnection(): Connection = {
    DriverManager.getConnection(url, username, password)
  }
}

//Whenever another part of our application calls getConnection(), it attempts to establish a database connection and returns a JDBC Connection object.