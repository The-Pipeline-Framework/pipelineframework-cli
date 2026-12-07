@echo off
setlocal
java -Djava.util.logging.manager=org.jboss.logmanager.LogManager -jar "%~dp0..\lib\tpf.jar" %*
