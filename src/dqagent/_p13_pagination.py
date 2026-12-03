"""The intentionally faulty bundled P13-FIX-01 baseline."""


def paginate(items: list[int], cursor: int, size: int) -> tuple[list[int], int | None]:
    page = items[cursor : cursor + size]
    stop = cursor + len(page)
    return page, stop if page else None
