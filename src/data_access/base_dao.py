from typing import Any, Dict, List, Optional, Tuple, Union

import pandas as pd
from async_lru import alru_cache

from src.data_access.db.async_database import AsyncDatabase


class BaseDAO:
    """Generic data access for one table; table-specific DAOs inherit it."""

    def __init__(self, db: AsyncDatabase, table_name: str):
        self.db = db
        self.table_name = table_name
        self.columns = []
        self.primary_keys = []

    async def init2(self) -> None:
        """Finish async set-up by reading the table's columns. Call once after construction."""
        await self.get_column_names()

    async def insert(
        self,
        data: Union[Dict[str, Any], pd.DataFrame, tuple, list],
        on_conflict: str = "IGNORE",
        update_cols: List[str] = None,
    ) -> int:
        """Insert one or many rows.

        Args:
            data: A record (dict, tuple or list), several records, or a DataFrame.
            on_conflict: "IGNORE", "UPDATE" or None.
            update_cols: Columns overwritten on conflict when on_conflict is "UPDATE".
                Defaults to every non-key column.

        Returns:
            Number of rows affected.
        """
        # If there is a conflict and on_conflict is UPDATE, then udpate_cols is used
        if update_cols is None:
            update_cols = [col for col in self.columns if col not in self.primary_keys]
        query, params, many = construct_insert_query(
            self.table_name, data, on_conflict, update_cols
        )
        return await self.db.execute_query(query, params, many=many, query_type="INSERT")

    async def update(self, identifier: Any, data: Dict[str, Any]) -> int:
        """Set columns on the row whose id is identifier.

        Args:
            identifier: Value of the row's id column.
            data: Column to new value.

        Returns:
            Number of rows affected.
        """
        set_clause = ", ".join([f"{key} = ?" for key in data.keys()])
        params = tuple(data.values()) + (identifier,)
        query = f"UPDATE {self.table_name} SET {set_clause} WHERE id = ?;"
        return await self.db.execute_query(query, params, query_type="UPDATE")

    async def delete(self, identifier: Any) -> int:
        """Delete the row whose id is identifier.

        Returns:
            Number of rows affected.
        """
        query = f"DELETE FROM {self.table_name} WHERE id = ?;"
        return await self.db.execute_query(query, (identifier,), query_type="DELETE")

    async def get(
        self, columns: list | tuple | str = "*", **kwargs
    ) -> Union[pd.DataFrame, List[Tuple]]:
        """Read rows matching the filters.

        Args:
            columns: Columns to select, as a list or a comma-separated string.
            **kwargs: Column to filter. A value, a list of values (IN), or a
                string with an operator such as ">= 5".

        Returns:
            Matching rows as a DataFrame.
        """
        if isinstance(columns, (tuple, list)):
            columns = ", ".join(columns)
        query = f"SELECT {columns} FROM {self.table_name}"
        params, where_clause = _create_filters(kwargs)
        query += f" WHERE {' AND '.join(where_clause)}" if where_clause else ""

        return await self.db.execute_query(query, params, return_type="DataFrame")

    async def get_all(self) -> Union[pd.DataFrame, List[Tuple]]:
        """Read every row of the table."""
        query = f"SELECT * FROM {self.table_name};"
        return await self.db.execute_query(query, return_type="DataFrame")

    @alru_cache
    async def table_exists(self) -> bool:
        """Report whether the table exists. Cached per DAO."""
        result = await self.db.execute_query(
            f"SELECT name FROM sqlite_master WHERE type = 'table' AND name = '{self.table_name}';"
        )
        return bool(result)

    async def get_column_names(self) -> None:
        """Read the table's columns into self.columns and its keys into self.primary_keys."""
        result = await self.db.execute_query(
            f"PRAGMA table_info({self.table_name})", query_type="SELECT"
        )
        columns = []
        for row in result:
            columns.append(row[1])
            if row[5] != 0:  # primary key
                self.primary_keys.append(row[1])
        self.columns = columns


def construct_insert_query(
    table: str,
    data: Union[Dict[str, Any], pd.DataFrame, tuple, list],
    on_conflict: Optional[str],
    update_cols: Optional[List[str]] = None,
) -> Tuple[str, Any, bool]:
    """Build a parameterized INSERT for data.

    Args:
        table: Table name.
        data: A record, several records, or a DataFrame.
        on_conflict: "IGNORE", "UPDATE" or None.
        update_cols: Columns overwritten on conflict when on_conflict is "UPDATE".

    Returns:
        (query, params, is_many), where is_many says to use executemany.

    Raises:
        ValueError: If data is empty or of an unsupported type.
    """
    if isinstance(data, pd.DataFrame):  # data is a DataFrame
        columns, placeholders, params, many = _construct_insert_query_dataframe(data)
    elif isinstance(data, (list, tuple)):
        columns, placeholders, params, many = _construct_insert_query_list(data)
    elif isinstance(data, dict):
        columns, placeholders, params, many = _construct_insert_query_dict(data)
    else:
        raise ValueError("Unsupported data type")

    on_conflict_clause = _construct_on_conflict_clause(on_conflict, update_cols)

    query = f"INSERT INTO {table}{columns} VALUES ({placeholders}){on_conflict_clause};"
    return query, params, many


def _construct_on_conflict_clause(
    on_conflict: Optional[str], update_cols: Optional[List[str]]
) -> str:
    # Handle ON CONFLICT clause
    if on_conflict == "UPDATE":
        if update_cols is None:
            raise ValueError(
                "update_cols must be provided when on_conflict is 'UPDATE'"
            )
        on_conflict_clause = " ON CONFLICT DO UPDATE SET "
        update_parts = [f"{col} = excluded.{col}" for col in update_cols]
        on_conflict_clause += ", ".join(update_parts)
    elif on_conflict == "IGNORE":
        on_conflict_clause = " ON CONFLICT DO NOTHING"
    elif on_conflict is None:
        on_conflict_clause = ""
    else:
        raise NotImplementedError(f"Unsupported on_conflict value: {on_conflict}")
    return on_conflict_clause


def _construct_insert_query_dict(data: Dict[str, Any]) -> Tuple[str, str, Any, bool]:
    if not data:
        raise ValueError("Cannot insert an empty dictionary")
    k = list(data.keys())[0]
    if isinstance(data[k], (list, tuple)):  # data is a dict of lists or tuple
        columns = " (" + ", ".join(data.keys()) + ")"
        placeholders = ", ".join(["?"] * len(data.keys()))
        params = [tuple(data[k][i] for k in data.keys()) for i in range(len(data[k]))]
        if len(data[k]) == 1:
            params = params[0]
            many = False
        else:
            many = True
    else:  # data is a dict of a single record
        columns = " (" + ", ".join(data.keys()) + ")"
        placeholders = ", ".join(["?"] * len(data.keys()))
        params = tuple(data.values())
        many = False
    return columns, placeholders, params, many


def _construct_insert_query_list(data: Union[list, tuple]) -> Tuple[str, str, Any, bool]:
    if not data:
        raise ValueError("Cannot insert an empty list or tuple")
    if isinstance(data[0], (list, tuple)):  # data is list/tuple of lists/tuples
        columns = ""
        placeholders = ", ".join(["?"] * len(data[0]))
        params = data
        many = True
    elif isinstance(data[0], dict):  # data is a list/tuple of dicts
        columns = " (" + ", ".join([key for key in data[0].keys()]) + ")"
        placeholders = ", ".join(["?"] * len(data[0]))
        params = [tuple(row.values()) for row in data]
        many = True
    else:  # Data is single record in a list or tuple
        columns = ""
        placeholders = ", ".join(["?"] * len(data))
        params = data
        many = False
    return columns, placeholders, params, many


def _construct_insert_query_dataframe(data: pd.DataFrame) -> Tuple[str, str, Any, bool]:
    if data.empty:
        raise ValueError("Cannot insert an empty DataFrame")
    columns = " (" + ", ".join(data.columns) + ")"
    placeholders = ", ".join(["?"] * len(data.columns))
    params = [tuple(row) for row in data.values]

    if len(data.index) == 1:
        params = params[0]
        many = False
    else:
        many = True
    return columns, placeholders, params, many


def _create_filters(kwargs: Dict[str, Any]) -> Tuple[List[Any], List[str]]:
    where_clause = []
    params = []
    for col, fltrs in kwargs.items():
        # standardize structure
        if isinstance(fltrs, str):
            fltrs = fltrs.split(",")
        elif not isinstance(fltrs, (list, tuple)):
            fltrs = [fltrs]

        in_values = []
        for fltr in fltrs:
            if isinstance(fltr, (int, float, bool, type(None))):
                in_values.append(fltr)

            # Extract operator and actual value
            elif isinstance(fltr, str):
                for op in [">=", "<=", "!=", "<>", ">", "<"]:
                    if op in fltr:
                        where_clause.append(f"{col} {op} ?")
                        params.append(fltr.split(op)[1].strip())
                        break
                else:
                    # TODO should check column type and adjust accordingly
                    in_values.append(fltr)
        if in_values:
            where_clause.append(
                "{} IN ({})".format(col, ", ".join("?" * len(in_values)))
            )
            params.extend(in_values)
    return params, where_clause
