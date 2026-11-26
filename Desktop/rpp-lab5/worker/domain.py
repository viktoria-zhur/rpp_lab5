from decimal import Decimal, ROUND_DOWN

def calculate(operation: dict, balance: int, purchase_points: int | None,
              purchase_customer: str | None, already_returned: bool):
    kind = operation["type"]
    if kind == "purchase":
        if purchase_points is not None:
            return 0, balance, "duplicate_purchase"
        points = int((Decimal(operation["amount"]) * Decimal("0.05")).to_integral_value(rounding=ROUND_DOWN))
        return points, balance + points, None
    if kind == "return":
        if purchase_points is None:
            return 0, balance, "purchase_not_found"
        if purchase_customer != operation["customer_id"]:
            return 0, balance, "customer_mismatch"
        if already_returned:
            return 0, balance, "already_returned"
        return -purchase_points, balance - purchase_points, None
    if kind == "redeem":
        points = int(operation["points"])
        limit = int((Decimal(operation["amount"]) * Decimal("0.30")).to_integral_value(rounding=ROUND_DOWN))
        if points > limit:
            return 0, balance, "limit_exceeded"
        if points > balance:
            return 0, balance, "insufficient_balance"
        return -points, balance - points, None
    raise ValueError("Неизвестный тип операции")
