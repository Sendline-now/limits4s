package limits4s.grafana

import metrics4s.grafana.{Dashboard, Panel, Row, ServiceFilter, Stat, Stats}

import limits4s.Operation
import limits4s.metrics.{LimitMetricDefinitions, LimitOutcome}

object LimitDashboard:
  private val definitions = LimitMetricDefinitions(Nil)

  import definitions.{decisions, duration, errors}

  private val stats: Stats =
    Stats(
      Stat.rate(decisions).where(_.operation === Operation.Attempt).where(_.outcome === LimitOutcome.Allowed).titled("Allowed, /s"),
      Stat.rate(decisions).where(_.operation === Operation.Attempt).where(_.outcome === LimitOutcome.Refused).titled("Refused, /s"),
      Stat.rate(errors).titled("Store failures, /s"),
    )

  val rows: List[Row] = List(
    Row("Which limits refuse?")(
      Panel.rate(decisions).where(_.operation === Operation.Attempt).where(_.outcome === LimitOutcome.Refused).by(_.limit).titled("Refused by limit, /s").fromZero,
      Panel.rate(decisions).where(_.operation === Operation.Attempt).where(_.outcome === LimitOutcome.Allowed).by(_.limit).titled("Allowed by limit, /s").fromZero,
    ),
    Row("Does the store answer?")(
      Panel
        .rate(decisions)
        .where(_.outcome.in(LimitOutcome.AllowedOnFailure, LimitOutcome.RefusedOnFailure))
        .by(_.limit)
        .by(_.outcome)
        .titled("Decided without the store, /s")
        .fromZero,
      Panel.rate(errors).by(_.limit).by(_.operation).titled("Store failures, /s").fromZero,
      Panel.latency(duration).by(_.operation),
    ),
  )

  val dashboard: Dashboard = Dashboard("limits4s", "limits4s", "limits", ServiceFilter.regex(".*"))((stats :: rows)*)
