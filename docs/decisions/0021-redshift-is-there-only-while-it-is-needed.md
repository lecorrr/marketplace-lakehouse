# 21. Redshift is there only while it is needed, and one address can reach it

2026-12-23

dbt needs a connection to Redshift, and it runs on somebody's desktop. The bill is somebody's own.

**Decision.**

- **Serverless, at the smallest size.** It costs money while it computes and nothing while it
  waits. A cluster of machines would cost it day and night.
- **In Stockholm.** An hour of computing costs a sixth less there than in Frankfurt, and Redshift
  starts at 4 RPUs there and at 8 in Frankfurt.
- **It stops by itself** at 8 RPU-hours a day and 20 a month. An alarm would only tell about the
  bill.
- **Open to the internet for one address**, in a network of its own, with TLS and a password that
  AWS makes up. The usual way is a network that nobody can reach from outside, and a VPN into it.
  AWS charges for a VPN by the hour, whether anybody works or not, and it would cost more than
  everything else here.
- **Made and deleted by a command.** Nothing in it is worth keeping: the lake can be loaded again
  from the shop, and the warehouse is made from the lake.

Redshift can also be asked through AWS's own interface, without any connection to it. But dbt's
adapter does not know that way, and there would have to be two ways of asking.

**Consequences.** Who changes the address, by a new line or a VPN, has to run `make aws-up` again.
A warehouse that people work with every day would need the network without the door.

**Since 0.7.0** Redshift is there only when it is asked for, with `make aws-up ENGINE=redshift`:
[decision 22](0022-athena-unless-redshift-is-asked-for.md).
