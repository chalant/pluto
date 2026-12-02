"""The stream of a book as messages: ``events.StreamEvent`` to and from ``protos/book.proto``'s ``BookEvent``.

Everything the fold needs is carried exactly: every slot of an order (its own status, absent triggers and reason stay
absent), a transaction's amount (a whole amount stays an ``int``), doubles, nanosecond UTC timestamps. An asset travels as
an ``Asset`` message, as in the orders of a strategy's batch, and is rebuilt by the receiver (assets compare by sid).
"""
import numpy as np
import pandas as pd
from google.protobuf import timestamp_pb2
from zipline.data.adjustments import Dividend, StockDividend
from zipline.finance.order import ORDER_STATUS, Order
from zipline.finance.transaction import Transaction

from pluto.broker_service import events
from pluto.coms.utils import conversions

from protos import book_pb2


def _stamp(ts: pd.Timestamp) -> timestamp_pb2.Timestamp:
    stamp = timestamp_pb2.Timestamp()
    stamp.FromNanoseconds(ts.value)
    return stamp


def _time(stamp) -> pd.Timestamp:
    return pd.Timestamp(stamp.ToNanoseconds(), tz='UTC')


def _optional(message, name, value):
    if value is not None:
        setattr(message, name, value)


def _number(value) -> book_pb2.Number:
    if isinstance(value, (int, np.integer)) and not isinstance(value, bool):
        return book_pb2.Number(whole=int(value))

    return book_pb2.Number(real=value)


def _from_number(number: book_pb2.Number):
    match number.WhichOneof('value'):
        case 'whole':
            return number.whole
        case 'real':
            return number.real
        case other:
            raise TypeError('a number without a value: {!r}'.format(other))


def order_to_message(order: Order) -> book_pb2.BookOrder:
    message = book_pb2.BookOrder(
        id=order.id,
        session_id=order.session_id,
        dt=_stamp(order.dt),
        created=_stamp(order.created),
        asset=conversions.to_proto_asset(order.asset),
        amount=_number(order.amount),
        filled=_number(order.filled),
        commission=order.commission,
        status=int(order._status),
        stop_reached=order.stop_reached,
        limit_reached=order.limit_reached,
        direction=order.direction)

    _optional(message, 'reason', order.reason)
    _optional(message, 'stop', order.stop)
    _optional(message, 'limit', order.limit)
    _optional(message, 'broker_order_id', order.broker_order_id)

    return message


def order_from_message(message: book_pb2.BookOrder) -> Order:
    order = Order(
        session_id=message.session_id,
        dt=_time(message.dt),
        asset=conversions.to_zp_asset(message.asset),
        amount=_from_number(message.amount),
        stop=message.stop if message.HasField('stop') else None,
        limit=message.limit if message.HasField('limit') else None,
        filled=_from_number(message.filled),
        commission=message.commission,
        id_=message.id)

    order.created = _time(message.created)
    order.reason = message.reason if message.HasField('reason') else None
    order._status = ORDER_STATUS(message.status)
    order.stop_reached = message.stop_reached
    order.limit_reached = message.limit_reached
    order.direction = message.direction
    order.broker_order_id = message.broker_order_id if message.HasField('broker_order_id') else None

    return order


def _transaction_to_message(transaction: Transaction) -> book_pb2.BookTransaction:
    message = book_pb2.BookTransaction(
        asset=conversions.to_proto_asset(transaction.asset),
        amount=_number(transaction.amount),
        dt=_stamp(transaction.dt),
        price=transaction.price)
    _optional(message, 'order_id', transaction.order_id)
    return message


def _transaction_from_message(message: book_pb2.BookTransaction) -> Transaction:
    return Transaction(
        conversions.to_zp_asset(message.asset),
        _from_number(message.amount),
        _time(message.dt),
        message.price,
        message.order_id if message.HasField('order_id') else None)


def to_message(stream_event: events.StreamEvent) -> book_pb2.BookEvent:
    message = book_pb2.BookEvent(
        sequence=stream_event.sequence,
        calendar_name=stream_event.calendar_name)

    _optional(message, 'strategy_id', stream_event.strategy_id)

    match stream_event.event:
        case events.OrderAccepted(order):
            message.order_accepted.CopyFrom(order_to_message(order))
        case events.OrderCancelled(order):
            message.order_cancelled.CopyFrom(order_to_message(order))
        case events.OrderExpired(order):
            message.order_expired.CopyFrom(order_to_message(order))
        case events.OrderRejected(order, reason):
            message.order_rejected.CopyFrom(
                book_pb2.OrderRejection(order=order_to_message(order), reason=reason))
        case events.OrderTriggered(order):
            message.order_triggered.CopyFrom(order_to_message(order))
        case events.Fill(order, transaction, commission):
            message.fill.CopyFrom(book_pb2.BookFill(
                order=order_to_message(order),
                transaction=_transaction_to_message(transaction),
                commission=commission))
        case events.Commission(asset, cost):
            message.commission.CopyFrom(
                book_pb2.BookCommission(asset=conversions.to_proto_asset(asset), cost=cost))
        case events.PricesMarked(dt, prices):
            message.prices_marked.CopyFrom(book_pb2.PricesMarkedEvent(
                dt=_stamp(dt),
                prices=[book_pb2.PriceMark(sid=sid, price=price) for sid, price in prices]))
        case events.Dividends(dt, cash_dividends, stock_dividends):
            message.dividends.CopyFrom(book_pb2.DividendsEvent(
                dt=_stamp(dt),
                cash_dividends=[
                    book_pb2.CashDividend(
                        asset=conversions.to_proto_asset(dividend.asset),
                        amount=dividend.amount,
                        pay_date=_stamp(dividend.pay_date))
                    for dividend in cash_dividends],
                stock_dividends=[
                    book_pb2.StockDividendPayout(
                        asset=conversions.to_proto_asset(dividend.asset),
                        payment_asset=conversions.to_proto_asset(dividend.payment_asset),
                        ratio=dividend.ratio,
                        pay_date=_stamp(dividend.pay_date))
                    for dividend in stock_dividends]))
        case events.SessionStarted(dt):
            message.session_started.CopyFrom(_stamp(dt))
        case events.Split(splits):
            message.split.CopyFrom(book_pb2.SplitEvent(
                splits=[book_pb2.SplitRatio(asset=conversions.to_proto_asset(asset), ratio=ratio)
                        for asset, ratio in splits]))
        case events.Expiry(transaction):
            message.expiry.CopyFrom(_transaction_to_message(transaction))
        case events.Revalued():
            message.revalued = True
        case events.Observed(clock_event, dt):
            message.observed.CopyFrom(book_pb2.ObservedEvent(clock_event=clock_event, dt=_stamp(dt)))
        case other:
            raise TypeError('not an event of a book: {!r}'.format(other))

    return message


def _event_from_message(message: book_pb2.BookEvent) -> events.Event:
    match message.WhichOneof('event'):
        case 'order_accepted':
            return events.OrderAccepted(order_from_message(message.order_accepted))
        case 'order_cancelled':
            return events.OrderCancelled(order_from_message(message.order_cancelled))
        case 'order_expired':
            return events.OrderExpired(order_from_message(message.order_expired))
        case 'order_rejected':
            return events.OrderRejected(
                order_from_message(message.order_rejected.order), message.order_rejected.reason)
        case 'order_triggered':
            return events.OrderTriggered(order_from_message(message.order_triggered))
        case 'fill':
            fill = message.fill
            return events.Fill(
                order_from_message(fill.order), _transaction_from_message(fill.transaction), fill.commission)
        case 'commission':
            return events.Commission(conversions.to_zp_asset(message.commission.asset), message.commission.cost)
        case 'prices_marked':
            marked = message.prices_marked
            return events.PricesMarked(_time(marked.dt), tuple((mark.sid, mark.price) for mark in marked.prices))
        case 'dividends':
            dividends = message.dividends
            return events.Dividends(
                _time(dividends.dt),
                tuple(Dividend(conversions.to_zp_asset(d.asset), d.amount, _time(d.pay_date))
                      for d in dividends.cash_dividends),
                tuple(StockDividend(
                    conversions.to_zp_asset(d.asset),
                    conversions.to_zp_asset(d.payment_asset),
                    d.ratio,
                    _time(d.pay_date)) for d in dividends.stock_dividends))
        case 'session_started':
            return events.SessionStarted(_time(message.session_started))
        case 'split':
            return events.Split(tuple(
                (conversions.to_zp_asset(split.asset), split.ratio) for split in message.split.splits))
        case 'expiry':
            return events.Expiry(_transaction_from_message(message.expiry))
        case 'revalued':
            return events.Revalued()
        case 'observed':
            return events.Observed(message.observed.clock_event, _time(message.observed.dt))
        case other:
            raise TypeError('a book event without an event: {!r}'.format(other))


def from_message(message: book_pb2.BookEvent) -> events.StreamEvent:
    return events.StreamEvent(
        message.strategy_id if message.HasField('strategy_id') else None,
        message.sequence,
        message.calendar_name,
        _event_from_message(message))
