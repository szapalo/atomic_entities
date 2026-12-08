
import typing
from typing import Literal
from sqlalchemy import (
    select, MappingResult, not_, and_, or_,
)

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.exc import IntegrityError
from psycopg.errors import UniqueViolation

from .. import utils
from ..utils import RelationalExpr, LogicalExpr, BooleanOps, LogicalOps, Field
import pandas as pd
_ITER_TYPES = (list, tuple)

LogicalOpMap = {
    LogicalOps.and_ : and_,
    LogicalOps.or_  : or_,
    LogicalOps.not_ : not_
}

# BooleanOpMap = {
#     BooleanOps.eq_ : 
# }

class SQLAPI:

    # To be defined through SQLEntityFactory    
    # _base_fields = []
    _table_ = None
    _engine_ = None 
    _base_fields = []
    _select_table = None
    _select_table_one = None
    _select_base_fields = None
    _column_labels_on_join = None
    _update_table = None
    _insert_table = None
    _delete_table = None
    _primary_key = None

    ## TODO :: ADD primary columns ! for insert + insert_many
    @classmethod
    def _get_column_lst(cls, field_names):
        if(field_names is None):
            return cls._table_.c.values()
        return [
            cls._table_.c[col] for col in field_names
            if col in cls._talbe_.c 
        ]
    
    @classmethod
    def _resolve_expression(cls, expr: RelationalExpr | LogicalExpr, depth=0):
        if isinstance(expr, LogicalExpr):
            return cls._resolve_logical_expression(expr, depth=depth+1)
        elif isinstance(expr, RelationalExpr):
            return cls._resolve_relational_expression(expr)
        else:
            raise Exception(f"Expression is not valid: {expr}")

    @classmethod
    def _resolve_logical_expression(cls, expr: LogicalExpr, depth=0):
        if depth > 4:
            raise Exception(
                "Too many nested logical operators. Reached depth limit."
            )
        resolved_lhs = cls._resolve_expression(expr.lhs, depth=depth)
        
        resolved_rhs = (
            expr.rhs if expr.rhs is None else # Condition if operation is not_ 
            cls._resolve_expression(expr.rhs, depth=depth) 
        )

        sql_operator = LogicalOpMap[expr.operator]
        if expr.operator == LogicalOps.not_:
            return sql_operator(resolved_lhs)
        else:
            return sql_operator(resolved_lhs, resolved_rhs)
        
    @classmethod
    def _resolve_relational_expression(cls, expr: RelationalExpr):
        # curr_column = expr.lhs.entity_cls._DS_API._table_.c[expr.lhs.name] 
        curr_column = cls._table_.c[expr.lhs.name]
        rhs_value = expr.rhs.entity_cls._DS_API._table_.c[expr.rhs.name] \
                    if isinstance(expr.rhs, Field) else expr.rhs
        match expr.operator:
            case BooleanOps.eq_:
                if isinstance(rhs_value, _ITER_TYPES) :
                    op = curr_column.in_(rhs_value)
                else:
                    op = curr_column == rhs_value
            case BooleanOps.in_:
                op = curr_column.in_(rhs_value)
            case BooleanOps.ne_:
                op = curr_column != rhs_value
            case BooleanOps.le_:
                op = curr_column <= rhs_value
            case BooleanOps.ge_:
                op = curr_column >= rhs_value
            case BooleanOps.lt_:
                op = curr_column < rhs_value
            case BooleanOps.gt_:
                op = curr_column > rhs_value
        return op

    @classmethod
    def _execute_select(cls, stmt, *args):
        """
        Applies for INSERT/UPDATE/DELETE.
        Handles conn.rollback() on exception
        """
        with cls._engine_.connect() as conn:
            return conn.execute(stmt, *args)

    @classmethod
    def _execute_write(cls, stmt, *args):
        """
        this applies for INSERT/UPDATE/DELETE.
        handles conn.rollback() on exception and conn.commit()
        """
        with cls._engine_.begin() as conn:
            return conn.execute(stmt, *args)


    @classmethod
    def _resolve_expressions(cls, exprs: typing.List[RelationalExpr]):
        return [cls._resolve_expression(expr) for expr in exprs]

    @classmethod
    def _resolve_join_table(cls, tgt_entity_cls, logical_expr: dict):
        logical_op = list(logical_expr.keys())[0]
        sql_op = LogicalOpMap[logical_op]
        
        relations_lst = logical_expr[logical_op]
        op_args = []
        
        for relation in relations_lst: 
            if isinstance(relation, RelationalExpr):
                op_args.append(tgt_entity_cls._DS_API._resolve_expression(relation))
            elif isinstance(relation, dict): # if logical_expression.resolved()
                op_args.append(cls._resolve_join_table(tgt_entity_cls, relation))
            else:
                raise Exception(f'Expression does not have a valid type: {relation}')

        return sql_op(*op_args)


    @classmethod
    def _resolve_join(cls, stmt, exprs: dict):
        if not exprs:
            return stmt
        result = cls._table_
        
        for entity_cls, expr in exprs.items():
            expr = utils.resolve_join_exprs(expr)
            tgt_table = entity_cls._DS_API._table_

            if isinstance(expr, RelationalExpr):
                resolved_expr = entity_cls._DS_API._resolve_expression(expr)
            elif isinstance(expr, dict): # if LogicalExpression.resolved
                resolved_expr = cls._resolve_join_table(entity_cls, expr)
            else:
                raise Exception(f'Join expression mismatch: {expr}')

            result = result.join(tgt_table, resolved_expr)
            stmt = stmt.add_columns(*entity_cls._DS_API._column_labels_on_join)

        return stmt.select_from(result)

    @classmethod
    def _resolve_filters(cls, filter: dict):
        return [
            (cls._table_.c[k].in_(v)) if isinstance(v, _ITER_TYPES)
            else (cls._table_.c[k] == v)
            for k,v in filter.items()
        ]

    @classmethod
    def _select_expr(
            cls, exprs: list = [], filters: dict = {}, 
            fields: typing.Any=None
    ):
        sql_exprs = cls._resolve_expressions(exprs) 
        sql_filters = cls._resolve_filters(filters)
        if not fields:
            select_clause = cls._select_base_fields
        elif fields == "*":
            select_clause = cls._select_table
        else:
            select_clause = select(*[cls._table_.c[f] for f in fields])
        return select_clause.where(*sql_exprs, *sql_filters)

    @classmethod
    def _find_statement(cls, exprs: list = [], filters: dict = {}, limit: int = None, 
             join : dict = {}, fields=None, **kwargs):
        kwargs.update(filters)
        stmt = cls._select_expr(exprs, kwargs, fields).limit(limit)
        return stmt if not join else cls._resolve_join(stmt, join) 
    
    @classmethod
    def find_query_str(cls, *args, **kwargs):
        return str(cls._find_statement(*args, **kwargs))

    @classmethod
    def find(cls, *args, **kwargs) -> MappingResult:
        stmt = cls._find_statement(*args, **kwargs)
        result = cls._execute_select(stmt).mappings().fetchall()
        return list(map(dict, result))

    @classmethod
    def find_pd(cls, *args, **kwargs) -> pd.DataFrame:
        query_str = cls.find_query_str(*args, **kwargs)
        return pd.read_sql(query_str, cls._engine_)
    
    @classmethod
    def find_one(cls, *args, **kwargs) -> typing.Dict[str, typing.Any]:
        stmt = cls._find_statement(*args, limit=1, **kwargs)
        result = cls._execute_select(stmt).mappings().fetchone()
        return dict(result) if result else None

    @classmethod
    def update(cls, exprs: list = [], data: dict = {}, **kwargs):
        kwargs.update(data)
        stmt = cls._update_table.where(
            *cls._resolve_expressions(exprs)
        ).values(**kwargs)
        cls._execute_write(stmt)

    @classmethod
    def insert(cls, data: dict = {}, 
               on_conflict: Literal["pk","ignore", None] = None, ):
        stmt = cls._insert_table.values(data)
        if on_conflict == "pk":
            stmt = stmt.on_conflict_do_nothing()

        try:
            result = cls._execute_write(stmt).inserted_primary_key
        except IntegrityError as e:
            if on_conflict != "ignore" or not isinstance(e.orig, UniqueViolation):
                raise
            return None

        return result[0] if len(cls._primary_key) == 1 else result


    @classmethod
    def insert_many(cls, data: typing.List[dict] = [], 
                    on_conflict: Literal['pk',None] = None):
        stmt = cls._insert_table
        if on_conflict == "pk":
            stmt = stmt.on_conflict_do_nothing()
        pk_rows = cls._execute_write(stmt, data).inserted_primary_key_rows
        # tuple of primary keys: e.g. ((111,),(112,),(113,))
        return (
            [r[0] for r in pk_rows] 
            if len(cls._primary_key) == 1 else pk_rows
        )

    @classmethod
    def delete(cls, exprs: list=[], filters: dict = {}):
        sql_exprs = cls._resolve_expressions(exprs) 
        sql_filters = cls._resolve_filters(filters)
        stmt = cls._delete_table.where(
            *sql_exprs, *sql_filters
        ).returning(cls._table.primary_key.columns)
        # normally delete function does not return anything
        # returning clause must be defined, 
        # which requires fetchall in connection session
        with cls._engine_.begin() as conn:
            return conn.execute(stmt).fetchall()
        


