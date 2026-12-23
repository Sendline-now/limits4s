package limits4s.metrics

import metrics4s.Metrics

import limits4s.*
import limits4s.metrics.internal.{Definitions, Outcome}

object LimitMetrics:
  def apply[F[*]](first: Limit, others: Limit*)(using metrics: Metrics[F], F: Effect[F]): F[LimiterObserver[F]] = all(first +: others)

  def all[F[*]](limits: Iterable[Limit])(using metrics: Metrics[F], F: Effect[F]): F[LimiterObserver[F]] = F.suspend {
    val names = limits.map(_.name).toList.distinct
    val known = names.toSet
    val defs  = new Definitions(names)
    F.flatMap(metrics.register(defs.decisions)) { decisions =>
      F.flatMap(metrics.register(defs.errors)) { errors =>
        F.map(metrics.register(defs.duration)) { duration =>
          def label(name: String): String                                   = if known.contains(name) then name else Definitions.Unregistered
          def record(op: Operation, name: String, result: Outcome): F[Unit] =
            decisions.inc((limit = label(name), operation = op, outcome = result))

          LimiterObserver {
            case LimiterEvent.Allowed(op, name)           => record(op, name, Outcome.Allowed)
            case LimiterEvent.Refused(op, name)           => record(op, name, Outcome.Refused)
            case LimiterEvent.AllowedOnFailure(op, name)  => record(op, name, Outcome.AllowedOnFailure)
            case LimiterEvent.RefusedOnFailure(op, name)  => record(op, name, Outcome.RefusedOnFailure)
            case LimiterEvent.StoreError(op, affected, _) =>
              affected.map(label).distinct.foldLeft(F.pure(())) { (acc, name) =>
                F.flatMap(acc)(_ => errors.inc((limit = name, operation = op)))
              }
            case LimiterEvent.StoreDuration(op, elapsed)  => duration.observe((operation = op), elapsed)
          }
        }
      }
    }
  }
  end all
