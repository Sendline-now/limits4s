package limits4s.metrics

import metrics4s.Metrics

import limits4s.*

object LimitMetrics:
  def apply[F[*]](first: Limit, others: Limit*)(using metrics: Metrics[F], F: Effect[F]): F[LimiterObserver[F]] = all(first +: others)

  def all[F[*]](limits: Iterable[Limit])(using metrics: Metrics[F], F: Effect[F]): F[LimiterObserver[F]] = F.suspend {
    val defs = LimitMetricDefinitions(limits)
    F.flatMap(metrics.register(defs.decisions)) { decisions =>
      F.flatMap(metrics.register(defs.errors)) { errors =>
        F.map(metrics.register(defs.duration)) { duration =>
          def record(op: Operation, name: String, result: LimitOutcome): F[Unit] =
            decisions.inc((limit = defs.label(name), operation = op, outcome = result))

          LimiterObserver {
            case LimiterEvent.Allowed(op, name)           => record(op, name, LimitOutcome.Allowed)
            case LimiterEvent.Refused(op, name)           => record(op, name, LimitOutcome.Refused)
            case LimiterEvent.AllowedOnFailure(op, name)  => record(op, name, LimitOutcome.AllowedOnFailure)
            case LimiterEvent.RefusedOnFailure(op, name)  => record(op, name, LimitOutcome.RefusedOnFailure)
            case LimiterEvent.StoreError(op, affected, _) =>
              affected.map(defs.label).distinct.foldLeft(F.pure(())) { (acc, name) =>
                F.flatMap(acc)(_ => errors.inc((limit = name, operation = op)))
              }
            case LimiterEvent.StoreDuration(op, elapsed)  => duration.observe((operation = op), elapsed)
          }
        }
      }
    }
  }
  end all
