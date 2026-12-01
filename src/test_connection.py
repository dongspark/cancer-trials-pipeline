import os
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()
engine = create_engine(
    f"postgresql+psycopg2://{os.getenv('AACT_USER')}:{os.getenv('AACT_PASSWORD')}"
    f"@{os.getenv('AACT_HOST')}:{os.getenv('AACT_PORT')}/{os.getenv('AACT_DB')}"
)
with engine.connect() as conn:
    print(conn.execute(text("SELECT COUNT(*) FROM ctgov.studies")).scalar())