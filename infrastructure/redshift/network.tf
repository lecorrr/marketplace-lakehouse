# Redshift gets a network of its own. It can be reached from the internet, because dbt runs on
# somebody's desktop, but from one address only.

data "aws_availability_zones" "all" {
  state = "available"

  filter {
    name   = "opt-in-status"
    values = ["opt-in-not-required"]
  }
}

resource "aws_vpc" "warehouse" {
  cidr_block           = "10.41.0.0/16"
  enable_dns_hostnames = true
  tags                 = { Name = "marketplace-lakehouse" }
}

# Redshift Serverless asks for two or three zones, depending on how it sends its own traffic.
resource "aws_subnet" "warehouse" {
  count             = 3
  vpc_id            = aws_vpc.warehouse.id
  availability_zone = data.aws_availability_zones.all.names[count.index]
  cidr_block        = cidrsubnet(aws_vpc.warehouse.cidr_block, 8, count.index)
  tags              = { Name = "marketplace-lakehouse-${count.index}" }
}

resource "aws_internet_gateway" "warehouse" {
  vpc_id = aws_vpc.warehouse.id
  tags   = { Name = "marketplace-lakehouse" }
}

resource "aws_route_table" "warehouse" {
  vpc_id = aws_vpc.warehouse.id
  tags   = { Name = "marketplace-lakehouse" }

  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.warehouse.id
  }
}

resource "aws_route_table_association" "warehouse" {
  count          = 3
  subnet_id      = aws_subnet.warehouse[count.index].id
  route_table_id = aws_route_table.warehouse.id
}

resource "aws_security_group" "warehouse" {
  name        = "marketplace-lakehouse"
  description = "Redshift, for one address"
  vpc_id      = aws_vpc.warehouse.id
}

resource "aws_vpc_security_group_ingress_rule" "me" {
  security_group_id = aws_security_group.warehouse.id
  description       = "Whoever has run make aws-up"
  cidr_ipv4         = "${var.my_address}/32"
  ip_protocol       = "tcp"
  from_port         = 5439
  to_port           = 5439
}
