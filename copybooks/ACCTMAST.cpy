      * ACCOUNT MASTER UNLOAD - FIXED LENGTH 60, EBCDIC (CP037)
       01  ACCT-RECORD.
           05  ACCT-NO             PIC X(10).
           05  CUST-ID             PIC X(10).
           05  PROD-CD             PIC X(4).
           05  OPEN-DATE           PIC 9(8).
           05  STATUS-CD           PIC X(1).
           05  LEDGER-BAL          PIC S9(11)V99 COMP-3.
           05  BRANCH-CD           PIC X(4).
           05  LAST-UPD-DATE       PIC 9(8).
           05  FILLER              PIC X(8).
