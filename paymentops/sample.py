"""A fixed synthetic workload. Can be safely replayed with stable business IDs."""
from .ledger import Event


def sample():
    for i in range(1, 49):
        pid = f"PAY-{8400 + i}"
        currency = ("USD", "USD", "SGD", "KRW")[i % 4]
        amount = (2143 * i + 377) % 26000 + 1100
        if currency == "KRW":
            amount *= 10
        payment = Event(f"CAP-{i}", pid, "payment", amount, currency)
        refund = Event(f"REF-{i}", pid, "refund", amount // 4, currency)
        if i == 3:
            yield refund
        if i != 5:
            yield payment
        if i % 7 == 0:
            yield payment
        if i % 6 == 0:
            yield refund
        if i == 7:
            yield Event("REF-7", pid, "refund", amount + 1, currency)
        if i in (2, 11, 25):
            continue
        net = amount - (refund.amount_minor if i % 6 == 0 or i == 3 else 0)
        net += {1: -900, 3: 2000, 8: -4100}.get(i, 0)
        yield Event(f"STL-{i}", pid, "settlement", net, "SGD" if i == 4 else currency)
