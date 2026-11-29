-- The entrypoint creates the mirror user with rights on the mirror database only.
-- Mirror also needs to read the binary log.
GRANT REPLICATION SLAVE, REPLICATION CLIENT, SELECT ON *.* TO 'mirror'@'%';
FLUSH PRIVILEGES;
