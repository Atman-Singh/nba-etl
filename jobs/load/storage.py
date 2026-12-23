import psycopg
import os
from dotenv import load_dotenv

class Storage:

    load_dotenv()

    @classmethod
    def rds(cls):
        return psycopg.connect(
            host=os.environ["DB_HOST"],
            port=os.environ["DB_PORT"],
            dbname=os.environ["DB_NAME"],
            user=os.environ["DB_USER"],
            password=os.environ["DB_PASSWORD"],
            sslmode="verify-full",
            sslrootcert="/app/certs/global-bundle.pem"
        )

