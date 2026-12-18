package org.example.model

case class Trade(
                  tradeId: String,
                  symbol: String,
                  quantity: Int,
                  price: Double,
                  side: String,
                  status: String
                )