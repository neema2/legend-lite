#!/bin/bash
# a JAVABIN that only writes the launcher's classpath to $CP_OUT
while [ $# -gt 0 ]; do if [ "$1" = "-classpath" ]; then echo "$2" > $CP_OUT; exit 0; fi; shift; done
