import logging
from typing import List, Tuple, Union

import pandas as pd

from src.data_access.base_dao import BaseDAO, _create_filters
from src.data_access.db.async_database import AsyncDatabase

_log = logging.getLogger("data_access.company")


class Company(BaseDAO):
    def __init__(self, db: AsyncDatabase):
        super().__init__(db, "Company")

    async def get(
        self, columns: list | tuple | str = "*", include_all: bool = False, **kwargs
    ) -> Union[pd.DataFrame, List[Tuple]]:
        """Read companies, by default only enabled ones on active exchanges and ticker types.

        Args:
            columns: Company columns to select, as a list or comma-separated string.
            include_all: Skip the enabled/exchange/ticker-type filters.
            **kwargs: Extra filters, as in BaseDAO.get.

        Returns:
            Matching companies as a DataFrame.
        """
        if isinstance(columns, str):
            columns = columns.replace(" ", "").split(",")
        for i in range(len(columns)):
            # Make sure we are selecting from the Company table only in case of duplicate column names
            if columns[i].startswith(self.table_name + "."):
                continue
            columns[i] = self.table_name + "." + columns[i]
        columns = ", ".join(columns)
        qry = f"SELECT {columns} FROM {self.table_name}"
        if not include_all:
            if "Company.enabled" not in kwargs:
                kwargs["Company.enabled"] = 1
            qry += (
                f" LEFT JOIN TickerType ON Company.ticker_type_id = TickerType.id"
                f" LEFT JOIN Exchange ON Company.primary_exchange = Exchange.market_id"
            )
        params, where_clause = _create_filters(kwargs)
        if not include_all:
            where_clause.append("Exchange.active IS NOT 0")
            where_clause.append("TickerType.enabled IS NOT 0")
        if where_clause:
            qry += f" WHERE {' AND '.join(where_clause)}"

        _log.debug("Query: %s", qry)

        return await self.db.execute_query(qry, params, return_type="DataFrame")
