import pytest

from orderflow.models import Order, split_into_parcels


def order(qty):
    return Order("T", "t@example.com", "LAMP-01", qty, 4999 * qty, "tok_visa", "1 Rd")


@pytest.mark.parametrize(
    "qty, sizes",
    [(1, [1]), (5, [5]), (12, [5, 5, 2]), (20, [5, 5, 5, 5])],
)
def test_split_into_parcels(qty, sizes):
    parcels = split_into_parcels(order(qty))
    assert [p.qty for p in parcels] == sizes
    assert [p.number for p in parcels] == list(range(1, len(sizes) + 1))
