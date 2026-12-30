package limits4s.metrics

import metrics4s.{Buckets, Counter, Histogram, LabelValue, MetricDef}

import limits4s.{Limit, Operation}

enum LimitOutcome derives LabelValue:
  case Allowed, Refused, AllowedOnFailure, RefusedOnFailure

final class LimitMetricDefinitions private (names: List[String]):
  private val known = names.toSet

  private given limitName: LabelValue[String]         = LabelValue.enumerated((names :+ LimitMetricDefinitions.Unregistered).distinct)(identity)
  private given operationLabel: LabelValue[Operation] = LabelValue.derived[Operation]

  val decisions =
    given decidingOperation: LabelValue[Operation] = LabelValue.enumerated(List(Operation.Attempt, Operation.Peek))(operationLabel.render)
    Counter("limits_decisions", "Rate limit decisions").labelled[(limit: String, operation: Operation, outcome: LimitOutcome)]

  val errors   = Counter("limits_store_errors", "Store failures by affected limit").labelled[(limit: String, operation: Operation)]
  val duration = Histogram.seconds("limits_store_duration_seconds", "Store call duration", Buckets.Normal).labelled[(operation: Operation)]

  val all: List[MetricDef] = List(decisions, errors, duration)

  private[metrics] def label(name: String): String = if known.contains(name) then name else LimitMetricDefinitions.Unregistered

object LimitMetricDefinitions:
  val Unregistered: String = "unregistered"

  def apply(limits: Iterable[Limit]): LimitMetricDefinitions = new LimitMetricDefinitions(limits.map(_.name).toList.distinct)
