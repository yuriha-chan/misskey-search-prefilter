cd /app
index-server &
sleep 2
index-relay $POSTGRES_HOST $POSTGRES_PORT $POSTGRES_DB $POSTGRES_USER $POSTGRES_PASSWORD localhost 8080
