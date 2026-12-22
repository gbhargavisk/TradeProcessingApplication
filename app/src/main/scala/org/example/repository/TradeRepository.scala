package org.example.repository

import org.example.config.DatabaseConfig
import org.example.model.Trade

import scala.util.Using                 //Using automatically closes resources such as database connections and prepared statements, even if an exception occurs.

object TradeRepository {

  def insertTrade(trade: Trade): Int = {

    val connection = DatabaseConfig.getConnection()

    Using.resource(connection) { conn =>         //It automatically closes the database connection when its block finishes.

      val query = "INSERT INTO Trades (tradeId, symbol, quantity, price, side, status) VALUES (?, ?, ?, ?, ?, ?)"

      Using.resource(conn.prepareStatement(query)) { statement =>       //- Creates a PreparedStatement and automatically closes when block finishes

        statement.setString(1, trade.tradeId)
        statement.setString(2, trade.symbol)
        statement.setInt(3, trade.quantity)
        statement.setDouble(4, trade.price)
        statement.setString(5, trade.side)
        statement.setString(6, trade.status)

        statement.executeUpdate()      //Executes the INSERT statement in SQL Server. It returns the number of rows affected. If one row is inserted, it returns 1.
      }
    }
  }

  def findExistingTradeIds(tradeIds: List[String]): Set[String] = {

    if (tradeIds.isEmpty) {
      Set.empty[String]
    } else {

      val connection = DatabaseConfig.getConnection()

      Using.resource(connection) { conn =>

        val placeholders =
          List.fill(tradeIds.size)("?").mkString(",")

        val query =
          s"SELECT tradeId FROM Trades WHERE tradeId IN ($placeholders)"

        Using.resource(conn.prepareStatement(query)) { statement =>

          tradeIds.zipWithIndex.foreach {
            case (id, index) =>
              statement.setString(index + 1, id)
          }

          Using.resource(statement.executeQuery()) { rs =>

            val existingIds = scala.collection.mutable.Set.empty[String]

            while (rs.next()) {
              existingIds += rs.getString("tradeId")
            }

            existingIds.toSet
          }
        }
      }
    }
  }

  def insertTradesBatch(trades: List[Trade]): Array[Int] = {

    val connection = DatabaseConfig.getConnection()

    Using.resource(connection) { conn =>

      conn.setAutoCommit(false)

      val query =
        "INSERT INTO Trades (tradeId, symbol, quantity, price, side, status) VALUES (?, ?, ?, ?, ?, ?)"

      try {
        Using.resource(conn.prepareStatement(query)) { statement =>

          trades.foreach { trade =>

            statement.setString(1, trade.tradeId)
            statement.setString(2, trade.symbol)
            statement.setInt(3, trade.quantity)
            statement.setDouble(4, trade.price)
            statement.setString(5, trade.side)
            statement.setString(6, trade.status)

            statement.addBatch()
          }

          val results = statement.executeBatch()

          conn.commit()

          results
        }

      } catch {
        case e: Exception =>
          conn.rollback()
          throw e
      }
    }
  }
}
/*
def insertTrade(trade: Trade): Unit = {
  // Prepare SQL INSERT statement
  // Set trade values
  // Execute the insert
}
 */
//JDBC's executeUpdate() returns the number of affected rows.
//- 1 = One row inserted successfully.
//- Otherwise = Insertion did not produce the expected result.