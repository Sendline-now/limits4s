package limits4s.metrics.internal

import metrics4s.{Buckets, Counter, Histogram, LabelValue}

import limits4s.Operation

private[limits4s] enum Outcome derives LabelValue:
  case Allowed, Refused, AllowedOnFailure, RefusedOnFailure

private[limits4s] final class Definitions(names: List[String]):
  private given limitName: LabelValue[String]         = LabelValue.enumerated((names :+ Definitions.Unregistered).distinct)(identity)
  private given operationLabel: LabelValue[Operation] = LabelValue.derived[Operation]

  val decisions =
    given decidingOperation: LabelValue[Operation] = LabelValue.enumerated(List(Operation.Attempt, Operation.Peek))(operationLabel.render)
    Counter("limits_decisions", "Rate limit decisions").labelled[(limit: String, operation: Operation, outcome: Outcome)]

  val errors   = Counter("limits_store_errors", "Store failures by affected limit").labelled[(limit: String, operation: Operation)]
  val duration = Histogram.seconds("limits_store_duration_seconds", "Store call duration", Buckets.Normal).labelled[(operation: Operation)]

private[limits4s] object Definitions:
  val Unregistered = "unregistered"
