FIX: 
 - Find() returns None if list is empty. Make it return EntityCOllection with []
 - find(field.in_([None])) does not work. it returns None!
# 
- Tuple Primary key (more than one field)
- Remove redundant "entity_links" in config, and rely on "target_entity" in "link_properties" 
- Validate existence of fields in config (e.g. properties, base_fields, source_field, target_field)
- Type Annotations for Entities
- Doctring !


1. validate config , for sanity 
2. make primary key optional in config (autodetect)
3. identify primary key(s) for sql '.returning(table.c.id)', instead of '.inserted_primary_key'
4. support multiple primary keys e.g. unique pairs pk 
1. identify unique fields for on-collision inserts (on_conflict_update(...))
2. base_keys must include source_field from linked properties -- this is an assertion 
3. make entities importable
4. dynamic control of base_fields on import
5. add join feature

ISSUES to FIX:
- find_by_id(None) returns None. but what if a record has id=None?

### Major Change:
Make executions async: 
SQLAlchemy 1.4+ ships an asyncio extension (sqlalchemy.ext.asyncio) with create_async_engine and AsyncSession. It requires an async driver, such as asyncpg for PostgreSQL. And since you decided to stay sync for now, you don't need it yet.

📌 What Changes
	Sync	Async
Engine	create_engine	create_async_engine
Session	Session	AsyncSession
Driver (PostgreSQL)	psycopg2 / psycopg	asyncpg (or psycopg 3 in async mode)
URL	postgresql+psycopg://...	postgresql+asyncpg://...
Execute	session.execute(...)	await session.execute(...)

# TODO: in case of collision: it is always better to attempt insert first, then perform a select/find query in case of insert collision
# Consider applying .on_conflict_do_nothing() + .returning()
"""
	stmt = (
		insert(table)
		.values(data)
		.on_conflict_do_nothing(
			index_elements=["unique_field"]
		)
		.returning(table.c.id)
	)
	row_id = connection.execute(stmt).scalar_one_or_none() # return id or None
	if row_id is None:
		stmt = (
			select(table.c.id)
			.where(table.c.unique_field == data["unique_field"])
		)
		row_id = connection.execute(stmt).scalar_one()
"""