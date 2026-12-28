      * DAILY POSTED TRANSACTIONS - FIXED LENGTH 80, EBCDIC (CP037)
       01  TRAN-RECORD.
           05  TXN-ID              PIC X(12).
           05  ACCT-NO             PIC X(10).
           05  TXN-DATE            PIC 9(8).
           05  TXN-TIME            PIC 9(6).
           05  DR-CR-IND           PIC X(1).
           05  TXN-CODE            PIC X(3).
           05  TXN-AMT             PIC S9(9)V99 COMP-3.
           05  CURRENCY-CD         PIC X(3).
           05  BRANCH-CD           PIC X(4).
           05  CHANNEL-CD          PIC X(3).
           05  FILLER              PIC X(24).
