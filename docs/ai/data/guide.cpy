       01  ACCT-REC.
           05  ACCT-NO            PIC X(10).
           05  ACCT-STATUS        PIC X.
               88  ACTIVE         VALUE 'A'.
               88  CLOSED         VALUES 'C' 'X'.
           05  OPEN-DATE          PIC 9(8).
           05  MONTH-BAL          PIC S9(9)V99 COMP-3 OCCURS 3 TIMES.
           05  FILLER             PIC X(3).
