package limits4s.internal

import scala.collection.mutable

private[limits4s] final class ExpiryIndex:
  private val groups   = mutable.LongMap.empty[mutable.HashSet[String]]
  private val branches = Vector.fill(9)(mutable.LongMap.empty[Long])

  def add(time: Long, key: String): Unit =
    groups
      .getOrElseUpdate(
        time, {
          update(time, insert = true)
          mutable.HashSet.empty[String]
        }
      )
      .add(key): Unit

  def remove(time: Long, key: String): Unit =
    val group = groups(time)
    group.remove(key): Unit
    if group.isEmpty then drop(time)

  def expire(now: Long)(evict: String => Unit): Unit =
    while groups.nonEmpty && earliest <= now do
      val time = earliest
      groups(time).foreach(evict)
      drop(time)

  private def drop(time: Long): Unit =
    groups.remove(time): Unit
    update(time, insert = false)

  private def earliest: Long =
    branches.reverseIterator.foldLeft(0L) { (prefix, level) =>
      (prefix << 6) | java.lang.Long.numberOfTrailingZeros(level(prefix)).toLong
    }

  private def update(time: Long, insert: Boolean): Unit =
    var value = time
    var depth = 0
    while depth < branches.length do
      val parent = value >>> 6
      val bit    = 1L << (value & 63L).toInt
      val level  = branches(depth)
      val mask   = level.getOrElse(parent, 0L)
      if insert
      then
        level.update(parent, mask | bit)
        if mask != 0 then return
      else if mask != bit
      then
        level.update(parent, mask & ~bit)
        return
      else level.remove(parent): Unit
      value = parent
      depth += 1
  end update
