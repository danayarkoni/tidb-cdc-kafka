-- Default application user/password
CREATE USER IF NOT EXISTS 'appuser'@'%' IDENTIFIED BY 'AppSecret!123';
GRANT ALL PRIVILEGES ON appdb.* TO 'appuser'@'%';
FLUSH PRIVILEGES;
