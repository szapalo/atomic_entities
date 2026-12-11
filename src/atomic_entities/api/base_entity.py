from __future__ import annotations
import inspect
from typing import Any, List, Mapping
from .. import utils

DataType = Mapping[str, Any]
LstDataType = List[DataType]
LstAny = List[Any]
FieldMap = Mapping[str, utils.Field]

# ------------------------------------------------------------------------------
# ----------------------- Collection -------------------------------------------
# ------------------------------------------------------------------------------

class EntityIterator:
    def __init__(self, collection: EntityCollection):
        self._collection = collection
        self._idx = 0

    def __next__(self):
        if self._idx < self._collection._len:
            if self._idx < len(self._collection._entities):
                result = self._collection._entities[self._idx]
            else:
                result = self._collection._entity_cls(
                    self._collection.data[self._idx]
                )
                self._collection._entities.append(result)
            self._idx += 1
            return result
        else:
            raise StopIteration


class EntityCollection:
    _entity_cls = None

    def __init__(self, data: LstDataType ) -> None:
        self.data = data
        self._len = len(data)
        self._entities = []
    
    def __len__(self) -> int:
        return self._len

    def __iter__(self):
        return EntityIterator(self)

    def __getitem__(self, key: int | str):
        match key:
            case int():
                key = key if key >= 0 else self._len + key
                if key >= len(self.data):
                    raise IndexError(
                        f"Index out of range: {key}. "
                        f"Collection len={self._len}"
                    )
                if key >= len(self._entities):
                    [
                        self._entities.append(
                            self._entity_cls(self.data[i])
                        ) for i in range(len(self._entities), key+1)
                    ]
                return self._entities[key]
            case str():
                return [d[key] for d in self.data]

    @property
    def entities(self):
        len_curr_ent = len(self.entities)
        if len_curr_ent < self._len:
            for i in range(len_curr_ent, self._len):
                self.entities.append(
                    self._entity_cls(self.data[i])
                )
        return self._entities
    
    def update(self, data: DataType):
        id_field = self._entity_cls._primary_field
        id_name = id_field.name
        expr = id_field.in_([d[id_name] for d in self.data])
        self._entity_cls._DS_API.update(expr, data)
        
        for d in self.data:
            d.update(data)


# ------------------------------------------------------------------------------
# ---------------------- Entity --------------------------------------------
# ------------------------------------------------------------------------------
class MetaEntity(type):
    def __repr__(cls):
        return f"Entity: {cls.__name__}"

class Entity(metaclass=MetaEntity):
    
    _collection_cls = EntityCollection
    _DS_API = None
    _primary_field: utils.Field = None # Field
    _all_keys : List[str] = None #
    field_map : FieldMap = None 

    def __init__(self, data: DataType, **kwargs):
        self._data = data
        self.id_ = data[self._primary_field.name]

    def __str__(self) -> str:
        return "{entity_type}(id={id})".format(
            entity_type = self.__class__.__name__,
            id = self.id_
        )

    def __repr__(self) -> str:
        return self.__str__()

    def __getitem__(self, item):
        if isinstance(item, utils.Field):
            item = item.name
        if item in self._mapper:
            item = self._mapper[item]
        return self._data[item]

    def __setitem__(self, item, value):
        if isinstance(item, utils.Field):
            item = item.name
        if item in self._mapper:
            item = self._mapper[item]
        self._data[item] = value

    def __call__(self, data: DataType = {}, **kwargs: Any) -> None:
        self._data.update(data)
        self._data.update(kwargs)

    def commit(self) -> None:
        new_data = self._data.copy()
        del new_data[self._primary_field.name]
        self.update(new_data)

    def refresh(self) -> DataType:
        current_data = self._DS_API.find_by_id(self.id_)
        updated_data = {
            k:v for k,v in current_data.items() if v != self._data[k] 
        }
        self._data.update(current_data)
        return updated_data

    # ------------------ Class Methods -----------------------------------------

    @classmethod
    def get_keys(cls):
        return cls._all_keys

    @classmethod
    def get_primary_key(cls):
        return cls._primary_key

    @classmethod
    def find_by_id(cls, id):
        result = cls._DS_API.find_one((cls._primary_field == id,))
        return cls(result) if result else None

    @classmethod
    def find_by_ids(cls, id_lst : LstAny) -> EntityCollection:
        return cls.find(cls._primary_field.in_(id_lst))

    @classmethod
    def find_by_key(cls, key):
        return cls.find_by_id(key)

    @classmethod
    def find_by_keys(cls, key_lst : LstAny):
        return cls.find_by_ids(key_lst)

    @classmethod
    def find_one(cls, *args, **kwargs):
        result = cls._DS_API.find_one(args, **kwargs)
        return cls(result) if result else None

    @classmethod
    def find(cls, *args, **kwargs):
        results = cls._DS_API.find(args, **kwargs)
        return cls._collection_cls(results) if results else None

    @classmethod
    def find_pd(cls, *args, **kwargs):
        return cls._DS_API.find_pd(args, **kwargs)

    @classmethod
    def insert(cls, data_: DataType = {}, ignore_conflict=None, **kwargs):
        return cls._DS_API.insert(
            dict(data_, **kwargs), 
            ignore_conflict=ignore_conflict
        )

    @classmethod
    def insert_many(cls, data: LstDataType, ignore_conflict=None, **kwargs):
        return cls._DS_API.insert_many(
            [dict(d, **kwargs) for d in data],
            ignore_conflict=ignore_conflict
        )
    
    @classmethod
    def delete(cls, *args, **kwargs):
        return cls._DS_API.delete(*args, **kwargs)
    # ------------------ Hybrid Methods ----------------------------------------
    
    def _self_update(self, data):
        self._cls_update((self._primary_field == self.id_,), data) 
        self._data.update(data)
        return data

    @classmethod
    def _cls_update(cls, exprs: list, kwargs: dict):
        return cls._DS_API.update(exprs, kwargs)

    @utils.class_or_instance_decorator
    def update(this, expressions=[], data: dict = {}, **kwargs):
        update_map = data | kwargs # we want kwargs to overwrite data
        
        if inspect.isclass(this):
            if not expressions:
                raise Exception("expression is required")
            return this._cls_update(expressions, update_map)
        else:
            return this._self_update(update_map)



# ------------------------------------------------------------------------------
# Link Classes
# ------------------------------------------------------------------------------
EntityCollection._entity_cls = Entity
Entity._collection_cls = EntityCollection

