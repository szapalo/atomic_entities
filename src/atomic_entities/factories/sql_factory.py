"""
Valid SQLite URL forms are:
 sqlite:///:memory: (or, sqlite://)
 sqlite:///relative/path/to/file.db
 sqlite:////absolute/path/to/file.db

"""
import signal # unlike 'aexit', it can run exit handles on termination/kill/error
# use 'signal' to disconnect
import os
import typing
from sqlalchemy import (
    create_engine, Engine, MetaData, Table, Column, MappingResult,
    Integer, String, select, update, insert, delete
)
from sqlalchemy.dialects.postgresql import insert as pg_insert

from . import base_factory
from ..api import sql_entity
# from ..utils import BinaryExpression, Field, BooleanOps

DATASOURCE_SUPPORT = {
    # "SQL":"sql?????",
    # "MySQL":"mysql????",
    # "Oracle":"something????????",
    "PostgreSQL":"postgresql+psycopg://",
    "SQLite": "sqlite://"
}

# ENV = {"PORT"}

# db_url = f"postgresql://username:password@{storage_ip}:5432/mydb"

MANDATORY_CONFIG_ENTRIES = [
    "table_name", "base_fields",
]

class SQLEntityFactory(base_factory.EntityFactory):
    def __init__(
            self, entity_name: str, config: dict,
            entities_factory: base_factory.Factory, table_name: str
    ) -> None:
        super().__init__(entity_name, config, entities_factory)
        
        self.table = entities_factory.metadata.tables[table_name]
        self.engine = entities_factory.engine

    # def get_all_fields(self):
    #     return [
    #         self.talbe.c[i] for i in self.table
    #     ]

    def _build_api(self):
        class APIClass(sql_entity.SQLAPI):
            pass
        
        APIClass._table_ = self.table
        APIClass._engine_ = self.engine
        APIClass._select_table = select(self.table)
        APIClass._update_table = update(self.table)
        APIClass._primary_key = self.table.primary_key.columns.keys()
        APIClass._insert_table = (
            pg_insert(self.table) 
            if self._parent_factory.config.get('datasource')=='PostgreSQL' 
            else insert(self.table)
        ) 
        APIClass._delete_table = delete(self.table)

        select_keys = self.get_select_keys()

        invalid_keys = set(select_keys).difference(self.table.columns.keys())
        if invalid_keys:
            raise Exception(
                f"Config Error: table {self.table.name} contains " \
                f"invalid keys '{invalid_keys}'. " \
                f"Valid Keys are : {self.table.columns.keys()}"
            )

        if select_keys == "*":
            APIClass._select_base_fields = APIClass._select_table
            base_columns = [c for c in self.table.columns]
        else:
            base_columns = [
                self.table.c[f] for f in select_keys
            ]
            APIClass._select_base_fields = select(*base_columns)
        
        APIClass._column_labels_on_join = [
            bc.label(f'{self.name}.{bc.name}') 
            for bc in base_columns
        ]

        self.entity_cls._DS_API =  APIClass

    def _build_collection_cls(self):
        super()._build_collection_cls()
        # self.collection_cls._DSC_API = sql_entity.SQLCollectionAPI

    def _build_entity_cls(self):
        super()._build_entity_cls()
        self._build_api()
        self.entity_cls._all_keys = self.table.columns.keys()

    def build_entity(self):
        result = super().build_entity()
        # self._build_api()
        return result

# db_url = f"postgresql://username:password@{storage_ip}:5432/mydb"


class Factory(base_factory.Factory):

    _entity_factory_cls = SQLEntityFactory

    def __init__(self, config) -> None:
        super().__init__(config)

        db_path = self.build_url()
        
        self.engine = create_engine(db_path)
        self.metadata = MetaData()
        self.metadata.reflect(bind=self.engine)
        self.table_names = self.metadata.tables.keys()

    def build_url(self):
        url = self.config.get('path')
        if url:
            return url
        env = self.config.get('env')
        if not env:
            raise Exception(
                "config requires 'path' or 'env' for engine connection"
            )
        datasource = DATASOURCE_SUPPORT[self.config['datasource']]
        ds_name = self.config['name']
        host = os.environ[f'{ds_name}_HOST']
        user = os.environ[f'{ds_name}_USERNAME']
        db_name = os.environ[f'{ds_name}_DBNAME']
        pwd = os.environ[f'{ds_name}_PWD']
        port = os.environ[f'{ds_name}_PORT']
        url = f'{datasource}{user}:{pwd}@{host}:{port}/{db_name}'
        return url 
