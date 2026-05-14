package project

import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import scala.util.Try

object Parser311 {

  private val dateFormatter = DateTimeFormatter.ofPattern("M/d/yyyy h:mm:ss a")

  case class Row311(
                     id:       String,
                     createdDate:     Option[LocalDateTime],
                     closedDate:      Option[LocalDateTime],
                     agency:          String,
                     agencyName:      String,
                     problemType:     String,
                     problemDetail:   String,
                     locationType:    String,
                     incidentZip:     String,
                     incidentAddress: String,
                     streetName:      String,
                     city:            String,
                     borough:         String,
                     status:          String,
                     communityBoard:  String,
                     councilDistrict: String,
                     policePrecinct:  String,
                     channelType:     String,
                     latitude:        Double,
                     longitude:       Double
                   )

  private def getFloat(s: String): Double =
    Try(s.trim.toDouble).getOrElse(0.0)

  private def getDate(s: String): Option[LocalDateTime] =
    Option(s.trim).filter(_.nonEmpty).flatMap { v =>
      Try(LocalDateTime.parse(v, dateFormatter)).toOption
    }

  def parse311(row: String): Option[Row311] = {
    val columns = row.split(",", -1)

    if (columns.length < 43) return None

    Some(Row311(
      id       = columns(0).trim,
      createdDate     = getDate(columns(1)),
      closedDate      = getDate(columns(2)),
      agency          = columns(3).trim,
      agencyName      = columns(4).trim,
      problemType     = columns(5).trim,
      problemDetail   = columns(6).trim,
      locationType    = columns(8).trim,
      incidentZip     = columns(9).trim,
      incidentAddress = columns(10).trim.toUpperCase,
      streetName      = columns(11).trim,
      city            = columns(17).trim.toUpperCase,
      borough         = columns(28).trim,
      status          = columns(20).trim,
      communityBoard  = columns(24).trim,
      councilDistrict = columns(25).trim,
      policePrecinct  = columns(26).trim,
      channelType     = columns(31).trim,
      latitude        = getFloat(columns(41)),
      longitude       = getFloat(columns(42))
    ))
  }
}